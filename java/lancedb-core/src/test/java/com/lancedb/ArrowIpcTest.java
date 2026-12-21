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
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.InvalidArrowFileException;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.namespace.DirectoryNamespace;
import org.lance.namespace.model.CountTableRowsRequest;
import org.lance.namespace.model.CreateTableRequest;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.ListTablesRequest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link ArrowIpc}. */
public class ArrowIpcTest {

  @Test
  public void emptyStreamPreservesNestedSchemaInOneZeroRowBatch() throws IOException {
    Map<String, String> schemaMetadata = new LinkedHashMap<>();
    schemaMetadata.put("owner", "search");
    schemaMetadata.put("version", "1");
    Field vector =
        new Field(
            "vector",
            new FieldType(
                false,
                new ArrowType.FixedSizeList(3),
                null,
                Collections.singletonMap("dimension", "3")),
            Collections.singletonList(
                Field.notNullable(
                    "item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))));
    Field details =
        new Field(
            "details",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(
                Field.notNullable("id", new ArrowType.Int(64, true)),
                Field.nullable("label", new ArrowType.Utf8())));
    Schema schema = new Schema(Arrays.asList(vector, details), schemaMetadata);

    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] ipcBytes = ArrowIpc.emptyStream(schema, allocator);
      try (ArrowStreamReader reader = ArrowIpc.openStreamReader(ipcBytes, allocator)) {
        assertEquals(schema, reader.getVectorSchemaRoot().getSchema());
        assertFalse(reader.getVectorSchemaRoot().getSchema().findField("vector").isNullable());
        assertTrue(reader.loadNextBatch());
        assertEquals(0, reader.getVectorSchemaRoot().getRowCount());
        assertFalse(reader.loadNextBatch());
      }
      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  @Test
  public void emptyStreamCreatesDirectoryNamespaceTable(@TempDir Path tempDir) throws Exception {
    Schema schema =
        new Schema(
            Arrays.asList(
                Field.notNullable("id", new ArrowType.Int(32, true)),
                Field.nullable("name", new ArrowType.Utf8())),
            Collections.singletonMap("source", "test"));
    List<String> tableId = Collections.singletonList("empty_table");

    try (BufferAllocator allocator = new RootAllocator();
        DirectoryNamespace namespace = new DirectoryNamespace()) {
      namespace.initialize(Collections.singletonMap("root", tempDir.toString()), allocator);
      namespace.createTable(
          new CreateTableRequest().id(tableId), ArrowIpc.emptyStream(schema, allocator));

      assertTrue(
          namespace
              .listTables(new ListTablesRequest().id(Collections.emptyList()))
              .getTables()
              .contains("empty_table"));
      assertEquals(
          0L, namespace.countTableRows(new CountTableRowsRequest().id(tableId)).getCount());
      DescribeTableResponse table = namespace.describeTable(new DescribeTableRequest().id(tableId));
      try (Dataset dataset = Dataset.open(table.getLocation(), allocator)) {
        assertEquals(schema, dataset.getSchema());
      }
    }
  }

  @Test
  public void emptyStreamRejectsNullAndDictionaryEncodedSchemas() {
    try (BufferAllocator allocator = new RootAllocator()) {
      Schema schema = new Schema(Collections.emptyList());
      assertThrows(NullPointerException.class, () -> ArrowIpc.emptyStream(null, allocator));
      assertThrows(NullPointerException.class, () -> ArrowIpc.emptyStream(schema, null));

      DictionaryEncoding encoding = new DictionaryEncoding(42L, false, new ArrowType.Int(32, true));
      Field dictionaryField =
          new Field(
              "category",
              new FieldType(true, new ArrowType.Int(32, true), encoding),
              Collections.emptyList());
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  ArrowIpc.emptyStream(
                      new Schema(Collections.singletonList(dictionaryField)), allocator));
      assertTrue(error.getMessage().contains("42"), error.getMessage());
    }
  }

  @Test
  public void openFileReaderReadsMultiBatchPayloadAndRandomBlocks() throws IOException {
    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] ipcBytes = writeIpcBytes(allocator, true);
      try (ArrowFileReader reader = ArrowIpc.openFileReader(ipcBytes, allocator)) {
        assertEquals(2, reader.getRecordBlocks().size());
        assertNotNull(reader.getMetaData());

        // Load second block before first to verify random-access seeks.
        reader.loadRecordBatch(reader.getRecordBlocks().get(1));
        assertEquals(
            Arrays.asList("3:charlie"), readCurrentBatchRows(reader.getVectorSchemaRoot()));

        reader.loadRecordBatch(reader.getRecordBlocks().get(0));
        assertEquals(
            Arrays.asList("1:alice", "2:bob"), readCurrentBatchRows(reader.getVectorSchemaRoot()));
      }
      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  @Test
  public void openStreamReaderReadsMultiBatchPayload() throws IOException {
    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] ipcBytes = writeIpcBytes(allocator, false);
      try (ArrowStreamReader reader = ArrowIpc.openStreamReader(ipcBytes, allocator)) {
        assertEquals(Arrays.asList("1:alice", "2:bob", "3:charlie"), readAllRows(reader));
      }
      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  @Test
  public void openReaderDetectsFileAndStreamFormats() throws IOException {
    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] fileBytes = writeIpcBytes(allocator, true);
      try (ArrowReader reader = ArrowIpc.openReader(fileBytes, allocator)) {
        assertInstanceOf(ArrowFileReader.class, reader);
        assertEquals(Arrays.asList("1:alice", "2:bob", "3:charlie"), readAllRows(reader));
      }

      byte[] streamBytes = writeIpcBytes(allocator, false);
      try (ArrowReader reader = ArrowIpc.openReader(streamBytes, allocator)) {
        assertInstanceOf(ArrowStreamReader.class, reader);
        assertEquals(Arrays.asList("1:alice", "2:bob", "3:charlie"), readAllRows(reader));
      }

      // Valid zero-batch (schema-only) payloads preserve schema and return no batches.
      byte[] emptyFile = writeIpcBytes(allocator, true, false);
      try (ArrowReader reader = ArrowIpc.openReader(emptyFile, allocator)) {
        assertInstanceOf(ArrowFileReader.class, reader);
        assertNotNull(reader.getVectorSchemaRoot().getSchema().findField("id"));
        assertNotNull(reader.getVectorSchemaRoot().getSchema().findField("name"));
        assertFalse(reader.loadNextBatch());
      }

      byte[] emptyStream = writeIpcBytes(allocator, false, false);
      try (ArrowReader reader = ArrowIpc.openReader(emptyStream, allocator)) {
        assertInstanceOf(ArrowStreamReader.class, reader);
        assertNotNull(reader.getVectorSchemaRoot().getSchema().findField("id"));
        assertNotNull(reader.getVectorSchemaRoot().getSchema().findField("name"));
        assertFalse(reader.loadNextBatch());
      }
      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  @Test
  public void byteArraySeekableByteChannelSupportsSeekReadAndBounds() throws IOException {
    byte[] payload = new byte[] {10, 20, 30, 40, 50};
    try (SeekableByteChannel channel = new ArrowIpc.ByteArraySeekableByteChannel(payload)) {
      assertTrue(channel.isOpen());
      assertEquals(0L, channel.position());
      assertEquals(5L, channel.size());

      ByteBuffer twoBytes = ByteBuffer.allocate(2);
      assertEquals(2, channel.read(twoBytes));
      assertArrayEquals(new byte[] {10, 20}, twoBytes.array());
      assertEquals(2L, channel.position());

      // Zero-remaining and read-only buffers follow ReadableByteChannel contract before EOF.
      assertEquals(0, channel.read(ByteBuffer.allocate(0)));
      assertEquals(2L, channel.position());
      assertThrows(
          IllegalArgumentException.class,
          () -> channel.read(ByteBuffer.allocate(2).asReadOnlyBuffer()));
      assertEquals(2L, channel.position());

      // Random seek forward and read past available length.
      assertSame(channel, channel.position(3L));
      ByteBuffer fourBytes = ByteBuffer.allocate(4);
      assertEquals(2, channel.read(fourBytes));
      assertEquals(2, fourBytes.position());
      assertEquals(40, fourBytes.get(0));
      assertEquals(50, fourBytes.get(1));
      assertEquals(5L, channel.position());

      // EOF returns -1, while zero-remaining and read-only checks precede EOF.
      ByteBuffer eofBuf = ByteBuffer.allocate(4);
      assertEquals(-1, channel.read(eofBuf));
      assertEquals(0, eofBuf.position());
      assertEquals(0, channel.read(ByteBuffer.allocate(0)));
      assertThrows(
          IllegalArgumentException.class,
          () -> channel.read(ByteBuffer.allocate(2).asReadOnlyBuffer()));
      assertEquals(5L, channel.position());

      // Seek past EOF is valid per SeekableByteChannel contract and reads -1.
      channel.position(100L);
      assertEquals(100L, channel.position());
      assertEquals(5L, channel.size());
      assertEquals(-1, channel.read(eofBuf));

      channel.position(Long.MAX_VALUE);
      assertEquals(Long.MAX_VALUE, channel.position());
      assertEquals(-1, channel.read(eofBuf));

      // Seek back to start after EOF.
      channel.position(1L);
      ByteBuffer oneByte = ByteBuffer.allocate(1);
      assertEquals(1, channel.read(oneByte));
      assertEquals(20, oneByte.get(0));

      // Negative position is rejected without mutating current position.
      assertThrows(IllegalArgumentException.class, () -> channel.position(-1L));
      assertEquals(2L, channel.position());

      // Read-only channel rejects write and truncate.
      assertThrows(NonWritableChannelException.class, () -> channel.write(ByteBuffer.allocate(1)));
      assertThrows(NonWritableChannelException.class, () -> channel.truncate(2L));
    }
  }

  @Test
  public void byteArraySeekableByteChannelThrowsAfterClose() throws IOException {
    SeekableByteChannel channel = new ArrowIpc.ByteArraySeekableByteChannel(new byte[] {1, 2, 3});
    channel.close();
    assertFalse(channel.isOpen());
    // Closing twice is a no-op.
    channel.close();
    assertFalse(channel.isOpen());

    assertThrows(ClosedChannelException.class, () -> channel.read(ByteBuffer.allocate(1)));
    assertThrows(ClosedChannelException.class, channel::position);
    assertThrows(ClosedChannelException.class, () -> channel.position(0L));
    assertThrows(ClosedChannelException.class, channel::size);
    assertThrows(ClosedChannelException.class, () -> channel.write(ByteBuffer.allocate(1)));
    assertThrows(ClosedChannelException.class, () -> channel.truncate(0L));
  }

  @Test
  public void nullInputsAreRejected() {
    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] empty = new byte[0];
      assertThrows(NullPointerException.class, () -> ArrowIpc.openFileReader(null, allocator));
      assertThrows(NullPointerException.class, () -> ArrowIpc.openFileReader(empty, null));
      assertThrows(NullPointerException.class, () -> ArrowIpc.openStreamReader(null, allocator));
      assertThrows(NullPointerException.class, () -> ArrowIpc.openStreamReader(empty, null));
      assertThrows(NullPointerException.class, () -> ArrowIpc.openReader(null, allocator));
      assertThrows(NullPointerException.class, () -> ArrowIpc.openReader(empty, null));
      assertThrows(
          NullPointerException.class, () -> new ArrowIpc.ByteArraySeekableByteChannel(null));
      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  @Test
  public void emptyAndTruncatedPayloadsFailWithoutLeakingMemory() throws IOException {
    BufferAllocator allocator = new RootAllocator();
    try {
      byte[] empty = new byte[0];
      try (ArrowFileReader reader = ArrowIpc.openFileReader(empty, allocator)) {
        assertThrows(InvalidArrowFileException.class, reader::loadNextBatch);
      }
      try (ArrowStreamReader reader = ArrowIpc.openStreamReader(empty, allocator)) {
        assertThrows(IOException.class, reader::loadNextBatch);
      }
      try (ArrowReader reader = ArrowIpc.openReader(empty, allocator)) {
        assertInstanceOf(ArrowStreamReader.class, reader);
        assertThrows(IOException.class, reader::loadNextBatch);
      }

      // Header-only or truncated Arrow IPC file payload routes to ArrowFileReader and fails.
      byte[] magicOnly = "ARROW1".getBytes(StandardCharsets.US_ASCII);
      try (ArrowReader reader = ArrowIpc.openReader(magicOnly, allocator)) {
        assertInstanceOf(ArrowFileReader.class, reader);
        assertThrows(InvalidArrowFileException.class, reader::loadNextBatch);
      }

      byte[] validFile = writeIpcBytes(allocator, true);
      byte[] truncatedFile = Arrays.copyOf(validFile, validFile.length - 8);
      try (ArrowReader reader = ArrowIpc.openReader(truncatedFile, allocator)) {
        assertInstanceOf(ArrowFileReader.class, reader);
        assertThrows(InvalidArrowFileException.class, reader::loadNextBatch);
      }

      byte[] validStream = writeIpcBytes(allocator, false);
      byte[] truncatedStream = Arrays.copyOf(validStream, 12);
      try (ArrowReader reader = ArrowIpc.openReader(truncatedStream, allocator)) {
        assertInstanceOf(ArrowStreamReader.class, reader);
        assertThrows(IOException.class, reader::loadNextBatch);
      }

      assertEquals(0L, allocator.getAllocatedMemory());
    } finally {
      allocator.close();
    }
  }

  private static byte[] writeIpcBytes(BufferAllocator allocator, boolean fileFormat)
      throws IOException {
    return writeIpcBytes(allocator, fileFormat, true);
  }

  private static byte[] writeIpcBytes(
      BufferAllocator allocator, boolean fileFormat, boolean includeBatches) throws IOException {
    Schema schema =
        new Schema(
            Arrays.asList(
                Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("name", new ArrowType.Utf8())));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      if (fileFormat) {
        try (ArrowFileWriter writer = new ArrowFileWriter(root, null, Channels.newChannel(out))) {
          if (includeBatches) {
            writeTwoBatches(root, writer);
          } else {
            writer.start();
            writer.end();
          }
        }
      } else {
        try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
          if (includeBatches) {
            writeTwoBatches(root, writer);
          } else {
            writer.start();
            writer.end();
          }
        }
      }
      return out.toByteArray();
    }
  }

  private static void writeTwoBatches(
      VectorSchemaRoot root, org.apache.arrow.vector.ipc.ArrowWriter writer) throws IOException {
    writer.start();

    root.allocateNew();
    IntVector idVector = (IntVector) root.getVector("id");
    VarCharVector nameVector = (VarCharVector) root.getVector("name");
    idVector.setSafe(0, 1);
    nameVector.setSafe(0, "alice".getBytes(StandardCharsets.UTF_8));
    idVector.setSafe(1, 2);
    nameVector.setSafe(1, "bob".getBytes(StandardCharsets.UTF_8));
    root.setRowCount(2);
    writer.writeBatch();

    root.allocateNew();
    idVector = (IntVector) root.getVector("id");
    nameVector = (VarCharVector) root.getVector("name");
    idVector.setSafe(0, 3);
    nameVector.setSafe(0, "charlie".getBytes(StandardCharsets.UTF_8));
    root.setRowCount(1);
    writer.writeBatch();

    writer.end();
  }

  private static List<String> readAllRows(ArrowReader reader) throws IOException {
    List<String> rows = new ArrayList<>();
    while (reader.loadNextBatch()) {
      rows.addAll(readCurrentBatchRows(reader.getVectorSchemaRoot()));
    }
    return rows;
  }

  private static List<String> readCurrentBatchRows(VectorSchemaRoot root) {
    IntVector idVector = (IntVector) root.getVector("id");
    VarCharVector nameVector = (VarCharVector) root.getVector("name");
    List<String> rows = new ArrayList<>(root.getRowCount());
    for (int row = 0; row < root.getRowCount(); row++) {
      rows.add(idVector.get(row) + ":" + new String(nameVector.get(row), StandardCharsets.UTF_8));
    }
    return rows;
  }
}
