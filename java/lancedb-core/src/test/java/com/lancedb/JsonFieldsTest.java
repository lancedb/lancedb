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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link JsonFields}. */
public class JsonFieldsTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CONTEXT = "test payload";
  private static final String FIELD = "count";

  @ParameterizedTest
  @ValueSource(
      longs = {
        Long.MIN_VALUE,
        -1L,
        0L,
        42L,
        Long.MAX_VALUE,
      })
  public void testRequiredAndOptionalLongAcceptSigned64BitBounds(long expected) throws Exception {
    JsonNode owner = MAPPER.readTree("{\"" + FIELD + "\":" + expected + "}");

    assertEquals(expected, JsonFields.requiredLong(owner, FIELD, CONTEXT));
    assertEquals(Long.valueOf(expected), JsonFields.optionalLong(owner, FIELD, CONTEXT));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "9223372036854775808",
        "-9223372036854775809",
        "1000000000000000000000000000000",
        "-1000000000000000000000000000000",
        "1e30"
      })
  public void testRequiredAndOptionalLongRejectOutOfRangeNumbers(String rawNumber)
      throws Exception {
    assertRejectsValue(rawNumber);
  }

  @Test
  public void testRequiredAndOptionalLongRejectHundredDigitIntegers() throws Exception {
    String hundredDigits = "9" + String.join("", Collections.nCopies(99, "9"));
    assertRejectsValue(hundredDigits);
    assertRejectsValue("-" + hundredDigits);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.5", "1.0", "\"1\"", "true", "false", "[]", "{}"})
  public void testRequiredAndOptionalLongRejectNonIntegerValues(String rawValue) throws Exception {
    assertRejectsValue(rawValue);
  }

  @Test
  public void testRequiredAndOptionalLongHandleMissingAndNullFields() throws Exception {
    JsonNode missing = MAPPER.readTree("{}");
    JsonNode explicitNull = MAPPER.readTree("{\"" + FIELD + "\":null}");

    IllegalStateException missingError =
        assertThrows(
            IllegalStateException.class, () -> JsonFields.requiredLong(missing, FIELD, CONTEXT));
    assertTrue(missingError.getMessage().contains(FIELD));

    IllegalStateException nullError =
        assertThrows(
            IllegalStateException.class,
            () -> JsonFields.requiredLong(explicitNull, FIELD, CONTEXT));
    assertTrue(nullError.getMessage().contains(FIELD));

    assertNull(JsonFields.optionalLong(missing, FIELD, CONTEXT));
    assertNull(JsonFields.optionalLong(explicitNull, FIELD, CONTEXT));
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 42L, Long.MAX_VALUE})
  public void testRequiredAndOptionalNonNegativeLongAcceptNonNegativeValues(long expected)
      throws Exception {
    JsonNode owner = MAPPER.readTree("{\"" + FIELD + "\":" + expected + "}");

    assertEquals(expected, JsonFields.requiredNonNegativeLong(owner, FIELD, CONTEXT));
    assertEquals(Long.valueOf(expected), JsonFields.optionalNonNegativeLong(owner, FIELD, CONTEXT));
  }

  @ParameterizedTest
  @ValueSource(longs = {-1L, Long.MIN_VALUE})
  public void testRequiredAndOptionalNonNegativeLongRejectNegativeValues(long negative)
      throws Exception {
    JsonNode owner = MAPPER.readTree("{\"" + FIELD + "\":" + negative + "}");

    IllegalStateException requiredError =
        assertThrows(
            IllegalStateException.class,
            () -> JsonFields.requiredNonNegativeLong(owner, FIELD, CONTEXT));
    assertTrue(requiredError.getMessage().contains(CONTEXT));
    assertTrue(requiredError.getMessage().contains(FIELD));
    assertTrue(requiredError.getMessage().contains("non-negative"));

    IllegalStateException optionalError =
        assertThrows(
            IllegalStateException.class,
            () -> JsonFields.optionalNonNegativeLong(owner, FIELD, CONTEXT));
    assertTrue(optionalError.getMessage().contains(CONTEXT));
    assertTrue(optionalError.getMessage().contains(FIELD));
    assertTrue(optionalError.getMessage().contains("non-negative"));
  }

  @Test
  public void testRequiredAndOptionalNonNegativeLongHandleMissingAndNullFields() throws Exception {
    JsonNode missing = MAPPER.readTree("{}");
    JsonNode explicitNull = MAPPER.readTree("{\"" + FIELD + "\":null}");

    assertThrows(
        IllegalStateException.class,
        () -> JsonFields.requiredNonNegativeLong(missing, FIELD, CONTEXT));
    assertThrows(
        IllegalStateException.class,
        () -> JsonFields.requiredNonNegativeLong(explicitNull, FIELD, CONTEXT));

    assertNull(JsonFields.optionalNonNegativeLong(missing, FIELD, CONTEXT));
    assertNull(JsonFields.optionalNonNegativeLong(explicitNull, FIELD, CONTEXT));
  }

  private static void assertRejectsValue(String rawValue) throws Exception {
    JsonNode owner = MAPPER.readTree("{\"" + FIELD + "\":" + rawValue + "}");

    IllegalStateException requiredError =
        assertThrows(
            IllegalStateException.class, () -> JsonFields.requiredLong(owner, FIELD, CONTEXT));
    assertTrue(requiredError.getMessage().contains(CONTEXT));
    assertTrue(requiredError.getMessage().contains(FIELD));

    IllegalStateException optionalError =
        assertThrows(
            IllegalStateException.class, () -> JsonFields.optionalLong(owner, FIELD, CONTEXT));
    assertTrue(optionalError.getMessage().contains(CONTEXT));
    assertTrue(optionalError.getMessage().contains(FIELD));
  }
}
