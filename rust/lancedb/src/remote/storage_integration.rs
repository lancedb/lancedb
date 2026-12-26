// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::{
    Array, BooleanArray, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use serde_json::Value;

use crate::storage_integration::{
    CreateStorageIntegrationRequest, SecretReference, StorageIntegrationInfo, StorageProvider,
};
use crate::utils::{validate_database_name, validate_namespace, validate_secret_name};
use crate::{Error, Result};

pub fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

pub(super) fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub(super) fn object_name(name: &str, namespace: &[String]) -> Result<String> {
    validate_secret_name(name)?;
    validate_namespace(namespace)?;
    Ok(identifier(name))
}

pub fn secret_name(reference: &SecretReference) -> Result<String> {
    validate_secret_name(&reference.name)?;
    validate_namespace(&reference.namespace_path)?;
    let mut parts = Vec::new();
    if let Some(database) = &reference.database {
        validate_database_name(database)?;
        parts.push(identifier(database));
    }
    if reference.namespace_path.is_empty() {
        parts.push(identifier("public"));
    } else {
        parts.extend(reference.namespace_path.iter().map(|name| identifier(name)));
    }
    parts.push(identifier(&reference.name));
    Ok(parts.join("."))
}

pub(super) fn create_sql(
    name: &str,
    namespace: &[String],
    request: &CreateStorageIntegrationRequest,
) -> Result<String> {
    let if_not_exists = if request.exist_ok {
        " IF NOT EXISTS"
    } else {
        ""
    };
    if request.storage_provider != StorageProvider::HuggingFace
        && request.huggingface_token_secret.is_some()
    {
        return Err(invalid(
            "Hugging Face credential options require storage_provider HUGGINGFACE",
        ));
    }
    if request.storage_provider == StorageProvider::HuggingFace {
        if request.aws_role_arn.is_some()
            || request.aws_access_key_id_secret.is_some()
            || request.aws_secret_access_key_secret.is_some()
            || request.aws_region.is_some()
            || request.azure_storage_account.is_some()
            || request.azure_tenant_id_secret.is_some()
            || request.azure_client_id_secret.is_some()
            || request.azure_client_secret_secret.is_some()
            || request.azure_storage_account_access_key_secret.is_some()
            || request.gcp_credentials_json_secret.is_some()
        {
            return Err(invalid(
                "Hugging Face integrations cannot contain AWS, Azure or GCP options",
            ));
        }
        let mut sql = format!(
            "CREATE STORAGE INTEGRATION{if_not_exists} {} STORAGE_PROVIDER = 'HUGGINGFACE' STORAGE_PREFIX = {}",
            object_name(name, namespace)?,
            literal(&request.storage_prefix)
        );
        if let Some(reference) = &request.huggingface_token_secret {
            sql.push_str(&format!(
                " HUGGINGFACE_TOKEN_SECRET = {}",
                secret_name(reference)?
            ));
        }
        return Ok(sql);
    }
    if request.storage_provider != StorageProvider::Gcp
        && request.gcp_credentials_json_secret.is_some()
    {
        return Err(invalid(
            "GCP credential options require storage_provider GCP",
        ));
    }
    if request.storage_provider == StorageProvider::Gcp {
        if request.aws_role_arn.is_some()
            || request.aws_access_key_id_secret.is_some()
            || request.aws_secret_access_key_secret.is_some()
            || request.aws_region.is_some()
            || request.azure_storage_account.is_some()
            || request.azure_tenant_id_secret.is_some()
            || request.azure_client_id_secret.is_some()
            || request.azure_client_secret_secret.is_some()
            || request.azure_storage_account_access_key_secret.is_some()
        {
            return Err(invalid(
                "GCP integrations cannot contain AWS or Azure options",
            ));
        }
        let reference = request
            .gcp_credentials_json_secret
            .as_ref()
            .ok_or_else(|| invalid("GCP integrations require gcp_credentials_json_secret"))?;
        return Ok(format!(
            "CREATE STORAGE INTEGRATION{if_not_exists} {} STORAGE_PROVIDER = 'GCP' STORAGE_PREFIX = {} GCP_CREDENTIALS_JSON_SECRET = {}",
            object_name(name, namespace)?,
            literal(&request.storage_prefix),
            secret_name(reference)?
        ));
    }
    if request.storage_provider == StorageProvider::Azure {
        if request.aws_role_arn.is_some()
            || request.aws_access_key_id_secret.is_some()
            || request.aws_secret_access_key_secret.is_some()
            || request.aws_region.is_some()
        {
            return Err(invalid("Azure integrations cannot contain AWS options"));
        }
        let account = request
            .azure_storage_account
            .as_ref()
            .filter(|account| !account.is_empty())
            .ok_or_else(|| invalid("Azure integrations require azure_storage_account"))?;
        let mut sql = format!(
            "CREATE STORAGE INTEGRATION{if_not_exists} {} STORAGE_PROVIDER = 'AZURE' STORAGE_PREFIX = {} STORAGE_AZURE_STORAGE_ACCOUNT = {}",
            object_name(name, namespace)?,
            literal(&request.storage_prefix),
            literal(account)
        );
        match (
            &request.azure_storage_account_access_key_secret,
            &request.azure_tenant_id_secret,
            &request.azure_client_id_secret,
            &request.azure_client_secret_secret,
        ) {
            (Some(reference), None, None, None) => {
                sql.push_str(&format!(
                    " STORAGE_AZURE_STORAGE_ACCOUNT_ACCESS_KEY_SECRET = {}",
                    secret_name(reference)?
                ));
            }
            (None, Some(tenant), Some(client), Some(secret)) => {
                for (key, reference) in [
                    ("STORAGE_AZURE_TENANT_ID_SECRET", tenant),
                    ("STORAGE_AZURE_CLIENT_ID_SECRET", client),
                    ("STORAGE_AZURE_CLIENT_SECRET_SECRET", secret),
                ] {
                    sql.push_str(&format!(" {key} = {}", secret_name(reference)?));
                }
            }
            _ => {
                return Err(invalid(
                    "Specify either azure_storage_account_access_key_secret or all three Azure service principal Secret references",
                ));
            }
        }
        return Ok(sql);
    }
    if request.azure_storage_account.is_some()
        || request.azure_tenant_id_secret.is_some()
        || request.azure_client_id_secret.is_some()
        || request.azure_client_secret_secret.is_some()
        || request.azure_storage_account_access_key_secret.is_some()
    {
        return Err(invalid("S3 integrations cannot contain Azure options"));
    }
    let mut sql = format!(
        "CREATE STORAGE INTEGRATION{if_not_exists} {} STORAGE_PROVIDER = 'S3' STORAGE_PREFIX = {}",
        object_name(name, namespace)?,
        literal(&request.storage_prefix)
    );
    match (
        &request.aws_role_arn,
        &request.aws_access_key_id_secret,
        &request.aws_secret_access_key_secret,
    ) {
        (Some(role), None, None) => {
            sql.push_str(&format!(" STORAGE_AWS_ROLE_ARN = {}", literal(role)))
        }
        (None, Some(key), Some(secret)) => sql.push_str(&format!(
            " STORAGE_AWS_ACCESS_KEY_ID_SECRET = {} STORAGE_AWS_SECRET_ACCESS_KEY_SECRET = {}",
            secret_name(key)?,
            secret_name(secret)?
        )),
        _ => {
            return Err(invalid(
                "Specify either an AWS role or both credential Secret references",
            ));
        }
    }
    if let Some(region) = &request.aws_region {
        sql.push_str(&format!(" STORAGE_AWS_REGION = {}", literal(region)));
    }
    Ok(sql)
}

pub fn string_value(column: &dyn Array, row: usize) -> Option<&str> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Some(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        Some(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<StringViewArray>() {
        Some(array.value(row))
    } else {
        None
    }
}

pub(super) fn decode_info(batches: &[RecordBatch]) -> Result<StorageIntegrationInfo> {
    let mut rows = batches.iter().filter(|batch| batch.num_rows() > 0);
    let batch = rows
        .next()
        .ok_or_else(|| invalid("SQL returned no storage integration"))?;
    if batch.num_rows() != 1 || rows.next().is_some() {
        return Err(invalid("SQL must return exactly one storage integration"));
    }
    let mut values = serde_json::Map::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let mut value = if column.is_null(0) {
            Value::Null
        } else if let Some(value) = string_value(column.as_ref(), 0) {
            Value::String(value.into())
        } else if let Some(array) = column.as_any().downcast_ref::<BooleanArray>() {
            Value::Bool(array.value(0))
        } else if let Some(array) = column.as_any().downcast_ref::<Int64Array>() {
            Value::from(array.value(0))
        } else {
            return Err(invalid(format!("Unexpected SQL type for {}", field.name())));
        };
        if matches!(
            field.name().as_str(),
            "namespace_path"
                | "aws_access_key_id_secret"
                | "aws_secret_access_key_secret"
                | "azure_tenant_id_secret"
                | "azure_client_id_secret"
                | "azure_client_secret_secret"
                | "azure_storage_account_access_key_secret"
                | "gcp_credentials_json_secret"
                | "huggingface_token_secret"
                | "trust_policy"
                | "permissions_policy"
        ) && let Some(json) = value.as_str()
        {
            value = serde_json::from_str(json)
                .map_err(|error| invalid(format!("Invalid {} metadata: {error}", field.name())))?;
        }
        values.insert(field.name().clone(), value);
    }
    serde_json::from_value(Value::Object(values))
        .map_err(|error| invalid(format!("Invalid storage integration SQL result: {error}")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn azure_account_access_key_sql_references_only_the_key_secret() {
        let mut request = CreateStorageIntegrationRequest::azure_with_account_access_key(
            "az://customer-data/raw/",
            "customeraccount",
            SecretReference::new("blob_key")
                .with_database("shared")
                .with_namespace(vec!["credentials".into()]),
        );
        let sql = create_sql("blobs", &[], &request).unwrap();
        assert!(sql.contains("STORAGE_AZURE_STORAGE_ACCOUNT = 'customeraccount'"));
        assert!(sql.contains(
            r#"STORAGE_AZURE_STORAGE_ACCOUNT_ACCESS_KEY_SECRET = "shared"."credentials"."blob_key""#
        ));
        assert!(!sql.contains("STORAGE_AZURE_TENANT_ID_SECRET"));
        assert!(!sql.contains("STORAGE_AZURE_CLIENT_ID_SECRET"));
        assert!(!sql.contains("STORAGE_AZURE_CLIENT_SECRET_SECRET"));

        request.azure_client_id_secret = Some(SecretReference::new("client"));
        assert!(create_sql("blobs", &[], &request).is_err());
    }

    #[test]
    fn create_if_not_exists_preserves_provider_options() {
        let secret = SecretReference::new("credential");
        let requests = [
            CreateStorageIntegrationRequest::s3("s3://bucket/", "role"),
            CreateStorageIntegrationRequest::s3_with_secrets(
                "s3://bucket/",
                secret.clone(),
                secret.clone(),
            ),
            CreateStorageIntegrationRequest::azure(
                "az://container/",
                "account",
                secret.clone(),
                secret.clone(),
                secret.clone(),
            ),
            CreateStorageIntegrationRequest::gcp("gs://bucket/", secret),
            CreateStorageIntegrationRequest::huggingface("hf://datasets/acme/data/"),
        ];
        for request in requests {
            let legacy_json = serde_json::to_value(&request).unwrap();
            assert!(legacy_json.get("exist_ok").is_none());
            let decoded: CreateStorageIntegrationRequest =
                serde_json::from_value(legacy_json).unwrap();
            assert!(!decoded.exist_ok);
            let strict = create_sql("raw", &[], &request).unwrap();
            let guarded = request.exist_ok(true);
            assert_eq!(serde_json::to_value(&guarded).unwrap()["exist_ok"], true);
            assert_eq!(
                create_sql("raw", &[], &guarded).unwrap(),
                strict.replacen(
                    "CREATE STORAGE INTEGRATION ",
                    "CREATE STORAGE INTEGRATION IF NOT EXISTS ",
                    1,
                )
            );
        }
    }

    #[test]
    fn sql_quotes_values_and_keeps_secret_root_namespace_explicit() {
        let role = CreateStorageIntegrationRequest::s3("s3://bucket/it's/", "role'value");
        let sql = create_sql("raw", &[], &role).unwrap();
        assert!(sql.contains("STORAGE_PREFIX = 's3://bucket/it''s/'"));
        assert!(sql.contains("STORAGE_AWS_ROLE_ARN = 'role''value'"));
        let reference = SecretReference::new("key").with_database("platform/raw");
        let static_config = CreateStorageIntegrationRequest::s3_with_secrets(
            "s3://bucket/raw/",
            reference.clone(),
            reference,
        );
        let sql = create_sql("raw", &["nested".into()], &static_config).unwrap();
        assert!(
            sql.contains("STORAGE_AWS_ACCESS_KEY_ID_SECRET = \"platform/raw\".\"public\".\"key\"")
        );
        assert!(create_sql("a/b", &[], &role).is_err());
    }

    #[test]
    fn gcp_sql_accepts_one_secret_object_and_rejects_mixed_modes() {
        let mut request = CreateStorageIntegrationRequest::gcp(
            "gs://customer-data/raw/",
            SecretReference::new("gcp")
                .with_database("shared")
                .with_namespace(vec!["credentials".into()]),
        );
        let sql = create_sql("gcs", &[], &request).unwrap();
        assert!(sql.contains("STORAGE_PROVIDER = 'GCP'"));
        assert!(sql.contains("GCP_CREDENTIALS_JSON_SECRET = \"shared\".\"credentials\".\"gcp\""));
        assert!(!sql.contains("STORAGE_AWS"));
        request.aws_region = Some("us-east-1".into());
        assert!(create_sql("gcs", &[], &request).is_err());
        request.aws_region = None;
        request.gcp_credentials_json_secret = None;
        assert!(create_sql("gcs", &[], &request).is_err());
    }

    #[test]
    fn azure_sql_uses_only_explicit_account_and_three_secret_objects() {
        let reference = SecretReference::new("credential")
            .with_database("shared")
            .with_namespace(vec!["credentials".into()]);
        let mut config = CreateStorageIntegrationRequest::azure(
            "az://container/raw/",
            "customeraccount",
            reference.clone(),
            reference.clone(),
            reference,
        );
        let sql = create_sql("blobs", &[], &config).unwrap();
        assert!(sql.contains("STORAGE_PROVIDER = 'AZURE'"));
        assert!(sql.contains("STORAGE_AZURE_STORAGE_ACCOUNT = 'customeraccount'"));
        assert!(sql.contains(
            "STORAGE_AZURE_CLIENT_SECRET_SECRET = \"shared\".\"credentials\".\"credential\""
        ));
        assert!(!sql.contains("STORAGE_AWS"));
        config.azure_tenant_id_secret = None;
        assert!(create_sql("blobs", &[], &config).is_err());
        config.aws_region = Some("us-east-1".into());
        assert!(create_sql("blobs", &[], &config).is_err());
    }

    #[test]
    fn sql_metadata_rejects_missing_rows_and_invalid_json() {
        assert!(decode_info(&[]).is_err());
        let batch = RecordBatch::try_from_iter([(
            "namespace_path",
            Arc::new(StringArray::from(vec!["invalid json"])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        assert!(
            decode_info(&[batch])
                .unwrap_err()
                .to_string()
                .contains("namespace_path")
        );
    }
}

#[cfg(test)]
mod huggingface_tests {
    use super::*;

    #[test]
    fn huggingface_renders_optional_secret_and_rejects_mixed_auth() {
        let mut request =
            CreateStorageIntegrationRequest::huggingface("hf://datasets/acme/private/raw/")
                .with_huggingface_token_secret(
                    SecretReference::new("token")
                        .with_database("shared")
                        .with_namespace(vec!["credentials".into()]),
                );
        let sql = create_sql("hub", &[], &request).unwrap();
        assert!(sql.contains("STORAGE_PROVIDER = 'HUGGINGFACE'"));
        assert!(sql.contains("HUGGINGFACE_TOKEN_SECRET = \"shared\".\"credentials\".\"token\""));
        request.gcp_credentials_json_secret = Some(SecretReference::new("gcp"));
        assert!(create_sql("hub", &[], &request).is_err());
        request.gcp_credentials_json_secret = None;
        request.huggingface_token_secret = None;
        assert!(
            !create_sql("hub", &[], &request)
                .unwrap()
                .contains("HUGGINGFACE_TOKEN_SECRET")
        );
    }
}
