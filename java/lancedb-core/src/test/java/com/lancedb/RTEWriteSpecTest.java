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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link RTEWriteSpec}. */
public class RTEWriteSpecTest {

  @ParameterizedTest
  @ValueSource(ints = {1, 1024})
  public void testBucketAcceptsDocumentedBounds(int numBuckets) {
    RTEWriteSpec spec = RTEWriteSpec.bucket("id", numBuckets);

    assertEquals(RTEWriteSpec.Sharding.BUCKET, spec.sharding());
    assertEquals("id", spec.column());
    assertEquals(Integer.valueOf(numBuckets), spec.numBuckets());
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1025})
  public void testBucketRejectsOutOfRangeValues(int numBuckets) {
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> RTEWriteSpec.bucket("id", numBuckets));

    assertTrue(exception.getMessage().contains("1"));
    assertTrue(exception.getMessage().contains("1024"));
  }

  @Test
  public void testIdentityAndUnshardedOmitBucketCount() {
    RTEWriteSpec identity = RTEWriteSpec.identity("tenant");
    assertEquals(RTEWriteSpec.Sharding.IDENTITY, identity.sharding());
    assertEquals("tenant", identity.column());
    assertNull(identity.numBuckets());

    RTEWriteSpec unsharded = RTEWriteSpec.unsharded();
    assertEquals(RTEWriteSpec.Sharding.UNSHARDED, unsharded.sharding());
    assertNull(unsharded.column());
    assertNull(unsharded.numBuckets());
  }
}
