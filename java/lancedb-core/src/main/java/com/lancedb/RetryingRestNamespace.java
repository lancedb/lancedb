/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.lancedb;

import org.apache.arrow.memory.BufferAllocator;
import org.lance.namespace.DynamicContextProvider;
import org.lance.namespace.RestNamespace;
import org.lance.namespace.model.AlterTableAddColumnsRequest;
import org.lance.namespace.model.AlterTableAddColumnsResponse;
import org.lance.namespace.model.AlterTableAlterColumnsRequest;
import org.lance.namespace.model.AlterTableAlterColumnsResponse;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.AlterTableDropColumnsResponse;
import org.lance.namespace.model.AlterTransactionRequest;
import org.lance.namespace.model.AlterTransactionResponse;
import org.lance.namespace.model.AnalyzeTableQueryPlanRequest;
import org.lance.namespace.model.BatchCommitTablesRequest;
import org.lance.namespace.model.BatchCommitTablesResponse;
import org.lance.namespace.model.BatchCreateTableVersionsRequest;
import org.lance.namespace.model.BatchCreateTableVersionsResponse;
import org.lance.namespace.model.BatchDeleteTableVersionsRequest;
import org.lance.namespace.model.BatchDeleteTableVersionsResponse;
import org.lance.namespace.model.CountTableRowsRequest;
import org.lance.namespace.model.CountTableRowsResponse;
import org.lance.namespace.model.CreateMaterializedViewRequest;
import org.lance.namespace.model.CreateMaterializedViewResponse;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.CreateNamespaceResponse;
import org.lance.namespace.model.CreateTableBranchRequest;
import org.lance.namespace.model.CreateTableBranchResponse;
import org.lance.namespace.model.CreateTableIndexRequest;
import org.lance.namespace.model.CreateTableIndexResponse;
import org.lance.namespace.model.CreateTableRequest;
import org.lance.namespace.model.CreateTableResponse;
import org.lance.namespace.model.CreateTableScalarIndexResponse;
import org.lance.namespace.model.CreateTableTagRequest;
import org.lance.namespace.model.CreateTableTagResponse;
import org.lance.namespace.model.CreateTableVersionRequest;
import org.lance.namespace.model.CreateTableVersionResponse;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DeleteFromTableRequest;
import org.lance.namespace.model.DeleteFromTableResponse;
import org.lance.namespace.model.DeleteTableBranchRequest;
import org.lance.namespace.model.DeleteTableBranchResponse;
import org.lance.namespace.model.DeleteTableTagRequest;
import org.lance.namespace.model.DeleteTableTagResponse;
import org.lance.namespace.model.DeregisterTableRequest;
import org.lance.namespace.model.DeregisterTableResponse;
import org.lance.namespace.model.DescribeNamespaceRequest;
import org.lance.namespace.model.DescribeNamespaceResponse;
import org.lance.namespace.model.DescribeTableIndexStatsRequest;
import org.lance.namespace.model.DescribeTableIndexStatsResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DescribeTableVersionRequest;
import org.lance.namespace.model.DescribeTableVersionResponse;
import org.lance.namespace.model.DescribeTransactionRequest;
import org.lance.namespace.model.DescribeTransactionResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropNamespaceResponse;
import org.lance.namespace.model.DropTableIndexRequest;
import org.lance.namespace.model.DropTableIndexResponse;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.DropTableResponse;
import org.lance.namespace.model.ExplainTableQueryPlanRequest;
import org.lance.namespace.model.GetTableStatsRequest;
import org.lance.namespace.model.GetTableStatsResponse;
import org.lance.namespace.model.GetTableTagVersionRequest;
import org.lance.namespace.model.GetTableTagVersionResponse;
import org.lance.namespace.model.InsertIntoTableRequest;
import org.lance.namespace.model.InsertIntoTableResponse;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTableBranchesRequest;
import org.lance.namespace.model.ListTableBranchesResponse;
import org.lance.namespace.model.ListTableIndicesRequest;
import org.lance.namespace.model.ListTableIndicesResponse;
import org.lance.namespace.model.ListTableTagsRequest;
import org.lance.namespace.model.ListTableTagsResponse;
import org.lance.namespace.model.ListTableVersionsRequest;
import org.lance.namespace.model.ListTableVersionsResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.MergeInsertIntoTableRequest;
import org.lance.namespace.model.MergeInsertIntoTableResponse;
import org.lance.namespace.model.NamespaceExistsRequest;
import org.lance.namespace.model.NamespaceExistsResponse;
import org.lance.namespace.model.QueryTableRequest;
import org.lance.namespace.model.QueryTableResponse;
import org.lance.namespace.model.RegisterTableRequest;
import org.lance.namespace.model.RegisterTableResponse;
import org.lance.namespace.model.RenameTableRequest;
import org.lance.namespace.model.RenameTableResponse;
import org.lance.namespace.model.RestoreTableRequest;
import org.lance.namespace.model.RestoreTableResponse;
import org.lance.namespace.model.TableExistsRequest;
import org.lance.namespace.model.TableExistsResponse;
import org.lance.namespace.model.UpdateTableRequest;
import org.lance.namespace.model.UpdateTableResponse;
import org.lance.namespace.model.UpdateTableSchemaMetadataRequest;
import org.lance.namespace.model.UpdateTableSchemaMetadataResponse;
import org.lance.namespace.model.UpdateTableTagRequest;
import org.lance.namespace.model.UpdateTableTagResponse;

import java.util.Map;
import java.util.concurrent.Callable;

/**
 * {@link RestNamespace} that retries throttled calls made on this object.
 *
 * <p>Extending {@link RestNamespace} keeps {@code Dataset.open} on the native handle, which does
 * not pass through these overrides. Credential refresh and namespace commits on that path are not
 * retried. Calls made on the client {@link LanceDbNamespaceClientBuilder#build()} returns are.
 *
 * <p>This instance is initialized directly via {@link #initialize(Map, BufferAllocator)} so it owns
 * the single native client handle. Native dataset, fragment, and commit entry points invoke {@code
 * RestNamespace}'s private {@code cloneNativeClient()} hook on {@code this}, so initializing this
 * instance keeps both Java calls and native handoffs on the same handle and {@link #close()}
 * lifecycle. Every public instance method {@link RestNamespace} declares is overridden so new RPC
 * methods cannot silently bypass retry coverage. Reads retry typed throttling, typed service
 * unavailable, and internal errors whose messages report an unparsed HTTP 429. Writes retry only
 * typed throttling. The budget is four attempts, with base waits of 250 ms, 500 ms, and 1000 ms,
 * plus up to 250 ms of jitter.
 */
final class RetryingRestNamespace extends RestNamespace {
  RetryingRestNamespace() {}

  @Override
  public void initialize(Map<String, String> configProperties, BufferAllocator allocator) {
    super.initialize(configProperties, allocator, null);
  }

  @Override
  public void initialize(
      Map<String, String> configProperties,
      BufferAllocator allocator,
      DynamicContextProvider contextProvider) {
    super.initialize(configProperties, allocator, contextProvider);
  }

  @Override
  public String namespaceId() {
    return super.namespaceId();
  }

  @Override
  public long getNativeHandle() {
    return super.getNativeHandle();
  }

  @Override
  public Map<String, Long> retrieveOpsMetrics() {
    return super.retrieveOpsMetrics();
  }

  @Override
  public void resetOpsMetrics() {
    super.resetOpsMetrics();
  }

  @Override
  public void close() {
    super.close();
  }

  @Override
  public ListNamespacesResponse listNamespaces(ListNamespacesRequest request) {
    return read(() -> super.listNamespaces(request));
  }

  @Override
  public DescribeNamespaceResponse describeNamespace(DescribeNamespaceRequest request) {
    return read(() -> super.describeNamespace(request));
  }

  @Override
  public CreateNamespaceResponse createNamespace(CreateNamespaceRequest request) {
    return write(() -> super.createNamespace(request));
  }

  @Override
  public DropNamespaceResponse dropNamespace(DropNamespaceRequest request) {
    return write(() -> super.dropNamespace(request));
  }

  @Override
  public NamespaceExistsResponse namespaceExists(NamespaceExistsRequest request) {
    return read(() -> super.namespaceExists(request));
  }

  @Override
  public ListTablesResponse listTables(ListTablesRequest request) {
    return read(() -> super.listTables(request));
  }

  @Override
  public DescribeTableResponse describeTable(DescribeTableRequest request) {
    return read(() -> super.describeTable(request));
  }

  @Override
  public RegisterTableResponse registerTable(RegisterTableRequest request) {
    return write(() -> super.registerTable(request));
  }

  @Override
  public TableExistsResponse tableExists(TableExistsRequest request) {
    return read(() -> super.tableExists(request));
  }

  @Override
  public DropTableResponse dropTable(DropTableRequest request) {
    return write(() -> super.dropTable(request));
  }

  @Override
  public DeregisterTableResponse deregisterTable(DeregisterTableRequest request) {
    return write(() -> super.deregisterTable(request));
  }

  @Override
  public CountTableRowsResponse countTableRows(CountTableRowsRequest request) {
    return read(() -> super.countTableRows(request));
  }

  @Override
  public CreateTableResponse createTable(CreateTableRequest request, byte[] requestData) {
    return write(() -> super.createTable(request, requestData));
  }

  @Override
  public DeclareTableResponse declareTable(DeclareTableRequest request) {
    return write(() -> super.declareTable(request));
  }

  @Override
  public RenameTableResponse renameTable(RenameTableRequest request) {
    return write(() -> super.renameTable(request));
  }

  @Override
  public InsertIntoTableResponse insertIntoTable(
      InsertIntoTableRequest request, byte[] requestData) {
    return write(() -> super.insertIntoTable(request, requestData));
  }

  @Override
  public MergeInsertIntoTableResponse mergeInsertIntoTable(
      MergeInsertIntoTableRequest request, byte[] requestData) {
    return write(() -> super.mergeInsertIntoTable(request, requestData));
  }

  @Override
  public UpdateTableResponse updateTable(UpdateTableRequest request) {
    return write(() -> super.updateTable(request));
  }

  @Override
  public DeleteFromTableResponse deleteFromTable(DeleteFromTableRequest request) {
    return write(() -> super.deleteFromTable(request));
  }

  @Override
  public QueryTableResponse queryTable(QueryTableRequest request) {
    return read(() -> super.queryTable(request));
  }

  @Override
  public CreateTableIndexResponse createTableIndex(CreateTableIndexRequest request) {
    return write(() -> super.createTableIndex(request));
  }

  @Override
  public ListTableIndicesResponse listTableIndices(ListTableIndicesRequest request) {
    return read(() -> super.listTableIndices(request));
  }

  @Override
  public DescribeTableIndexStatsResponse describeTableIndexStats(
      DescribeTableIndexStatsRequest request, String indexName) {
    return read(() -> super.describeTableIndexStats(request, indexName));
  }

  @Override
  public DescribeTransactionResponse describeTransaction(DescribeTransactionRequest request) {
    return read(() -> super.describeTransaction(request));
  }

  @Override
  public AlterTransactionResponse alterTransaction(AlterTransactionRequest request) {
    return write(() -> super.alterTransaction(request));
  }

  @Override
  public ListTableVersionsResponse listTableVersions(ListTableVersionsRequest request) {
    return read(() -> super.listTableVersions(request));
  }

  @Override
  public CreateTableVersionResponse createTableVersion(CreateTableVersionRequest request) {
    return write(() -> super.createTableVersion(request));
  }

  @Override
  public DescribeTableVersionResponse describeTableVersion(DescribeTableVersionRequest request) {
    return read(() -> super.describeTableVersion(request));
  }

  @Override
  public BatchCreateTableVersionsResponse batchCreateTableVersions(
      BatchCreateTableVersionsRequest request) {
    return write(() -> super.batchCreateTableVersions(request));
  }

  @Override
  public BatchCommitTablesResponse batchCommitTables(BatchCommitTablesRequest request) {
    return write(() -> super.batchCommitTables(request));
  }

  @Override
  public BatchDeleteTableVersionsResponse batchDeleteTableVersions(
      BatchDeleteTableVersionsRequest request) {
    return write(() -> super.batchDeleteTableVersions(request));
  }

  @Override
  public CreateTableScalarIndexResponse createTableScalarIndex(CreateTableIndexRequest request) {
    return write(() -> super.createTableScalarIndex(request));
  }

  @Override
  public DropTableIndexResponse dropTableIndex(DropTableIndexRequest request, String indexName) {
    return write(() -> super.dropTableIndex(request, indexName));
  }

  @Override
  public ListTablesResponse listAllTables(ListTablesRequest request) {
    return read(() -> super.listAllTables(request));
  }

  @Override
  public RestoreTableResponse restoreTable(RestoreTableRequest request) {
    return write(() -> super.restoreTable(request));
  }

  @Override
  public UpdateTableSchemaMetadataResponse updateTableSchemaMetadata(
      UpdateTableSchemaMetadataRequest request) {
    return write(() -> super.updateTableSchemaMetadata(request));
  }

  @Override
  public GetTableStatsResponse getTableStats(GetTableStatsRequest request) {
    return read(() -> super.getTableStats(request));
  }

  @Override
  public String explainTableQueryPlan(ExplainTableQueryPlanRequest request) {
    return read(() -> super.explainTableQueryPlan(request));
  }

  @Override
  public String analyzeTableQueryPlan(AnalyzeTableQueryPlanRequest request) {
    return read(() -> super.analyzeTableQueryPlan(request));
  }

  @Override
  public AlterTableAddColumnsResponse alterTableAddColumns(AlterTableAddColumnsRequest request) {
    return write(() -> super.alterTableAddColumns(request));
  }

  @Override
  public AlterTableAlterColumnsResponse alterTableAlterColumns(
      AlterTableAlterColumnsRequest request) {
    return write(() -> super.alterTableAlterColumns(request));
  }

  @Override
  public AlterTableDropColumnsResponse alterTableDropColumns(AlterTableDropColumnsRequest request) {
    return write(() -> super.alterTableDropColumns(request));
  }

  @Override
  public ListTableTagsResponse listTableTags(ListTableTagsRequest request) {
    return read(() -> super.listTableTags(request));
  }

  @Override
  public GetTableTagVersionResponse getTableTagVersion(GetTableTagVersionRequest request) {
    return read(() -> super.getTableTagVersion(request));
  }

  @Override
  public CreateTableTagResponse createTableTag(CreateTableTagRequest request) {
    return write(() -> super.createTableTag(request));
  }

  @Override
  public DeleteTableTagResponse deleteTableTag(DeleteTableTagRequest request) {
    return write(() -> super.deleteTableTag(request));
  }

  @Override
  public UpdateTableTagResponse updateTableTag(UpdateTableTagRequest request) {
    return write(() -> super.updateTableTag(request));
  }

  @Override
  public CreateTableBranchResponse createTableBranch(CreateTableBranchRequest request) {
    return write(() -> super.createTableBranch(request));
  }

  @Override
  public ListTableBranchesResponse listTableBranches(ListTableBranchesRequest request) {
    return read(() -> super.listTableBranches(request));
  }

  @Override
  public DeleteTableBranchResponse deleteTableBranch(DeleteTableBranchRequest request) {
    return write(() -> super.deleteTableBranch(request));
  }

  @Override
  public CreateMaterializedViewResponse createMaterializedView(
      CreateMaterializedViewRequest request) {
    return write(() -> super.createMaterializedView(request));
  }

  private static <T> T read(Callable<T> action) {
    return ThrottleRetry.call(action, true);
  }

  private static <T> T write(Callable<T> action) {
    return ThrottleRetry.call(action, false);
  }
}
