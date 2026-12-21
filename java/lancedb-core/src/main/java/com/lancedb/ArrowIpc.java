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
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.Objects;

/**
 * Helpers for creating Apache Arrow IPC streams and reading IPC bytes returned by LanceDB
 * Enterprise queries.
 *
 * <p>Callers should close the returned {@link ArrowReader} (for example, in a try-with-resources
 * block) so off-heap Arrow buffers are released back to the {@link BufferAllocator}.
 */
public final class ArrowIpc {
  private static final byte[] ARROW_FILE_MAGIC = new byte[] {'A', 'R', 'R', 'O', 'W', '1'};

  private ArrowIpc() {}

  /**
   * Creates an Arrow IPC stream containing {@code schema} and zero rows.
   *
   * <p>The stream contains one empty record batch because the Lance directory namespace rejects
   * streams with no batches.
   *
   * @param schema Schema for the empty stream.
   * @param allocator Allocator used to create the empty record batch.
   * @return Arrow IPC stream bytes.
   * @throws IllegalArgumentException if a dictionary-encoded field has no dictionary values.
   * @throws NullPointerException if {@code schema} or {@code allocator} is null.
   * @throws UncheckedIOException if the in-memory stream cannot be written.
   */
  public static byte[] emptyStream(Schema schema, BufferAllocator allocator) {
    Objects.requireNonNull(schema, "schema must not be null");
    Objects.requireNonNull(allocator, "allocator must not be null");

    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        DictionaryProvider.MapDictionaryProvider dictionaries =
            new DictionaryProvider.MapDictionaryProvider();
        ArrowStreamWriter writer = new ArrowStreamWriter(root, dictionaries, output)) {
      writer.start();
      writer.writeBatch();
      writer.end();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create an empty Arrow IPC stream", e);
    }
    return output.toByteArray();
  }

  /**
   * Opens an {@link ArrowFileReader} over an in-memory Arrow IPC file payload.
   *
   * <p>The reader validates the Arrow file footer lazily when the schema ({@link
   * ArrowFileReader#getVectorSchemaRoot()}), record blocks ({@link
   * ArrowFileReader#getRecordBlocks()}), or batches ({@link ArrowFileReader#loadNextBatch()}) are
   * first read. {@link ArrowFileReader#getMetaData()} returns footer metadata only after one of
   * those methods initializes the reader; do not call {@code initialize()} directly.
   *
   * @param ipcBytes Raw Arrow IPC file bytes.
   * @param allocator Allocator used for reading record batches.
   * @return An {@link ArrowFileReader} backed by {@code ipcBytes}.
   */
  public static ArrowFileReader openFileReader(byte[] ipcBytes, BufferAllocator allocator) {
    Objects.requireNonNull(ipcBytes, "ipcBytes must not be null");
    Objects.requireNonNull(allocator, "allocator must not be null");
    return new ArrowFileReader(new ByteArraySeekableByteChannel(ipcBytes), allocator);
  }

  /**
   * Opens an {@link ArrowStreamReader} over an in-memory Arrow IPC stream payload.
   *
   * @param ipcBytes Raw Arrow IPC stream bytes.
   * @param allocator Allocator used for reading record batches.
   * @return An {@link ArrowStreamReader} backed by {@code ipcBytes}.
   */
  public static ArrowStreamReader openStreamReader(byte[] ipcBytes, BufferAllocator allocator) {
    Objects.requireNonNull(ipcBytes, "ipcBytes must not be null");
    Objects.requireNonNull(allocator, "allocator must not be null");
    return new ArrowStreamReader(new ByteArrayInputStream(ipcBytes), allocator);
  }

  /**
   * Opens an {@link ArrowReader} by detecting whether {@code ipcBytes} uses Arrow IPC file format
   * or Arrow IPC stream format.
   *
   * <p>Payloads starting with the 6-byte {@code ARROW1} file magic header are opened with {@link
   * #openFileReader(byte[], BufferAllocator)}. All other payloads (including empty or non-magic
   * bytes) are opened with {@link #openStreamReader(byte[], BufferAllocator)}. Truncated file
   * payloads fail with {@link org.apache.arrow.vector.ipc.InvalidArrowFileException} or {@link
   * IOException}, and empty or truncated stream payloads fail with {@link IOException} when the
   * reader initializes on first read.
   *
   * @param ipcBytes Raw Arrow IPC bytes.
   * @param allocator Allocator used for reading record batches.
   * @return An {@link ArrowFileReader} or {@link ArrowStreamReader} backed by {@code ipcBytes}.
   */
  public static ArrowReader openReader(byte[] ipcBytes, BufferAllocator allocator) {
    Objects.requireNonNull(ipcBytes, "ipcBytes must not be null");
    Objects.requireNonNull(allocator, "allocator must not be null");
    if (isArrowFile(ipcBytes)) {
      return openFileReader(ipcBytes, allocator);
    }
    return openStreamReader(ipcBytes, allocator);
  }

  private static boolean isArrowFile(byte[] ipcBytes) {
    if (ipcBytes.length < ARROW_FILE_MAGIC.length) {
      return false;
    }
    for (int i = 0; i < ARROW_FILE_MAGIC.length; i++) {
      if (ipcBytes[i] != ARROW_FILE_MAGIC[i]) {
        return false;
      }
    }
    return true;
  }

  static final class ByteArraySeekableByteChannel implements SeekableByteChannel {
    private final byte[] data;
    private long position = 0;
    private boolean open = true;

    ByteArraySeekableByteChannel(byte[] data) {
      this.data = Objects.requireNonNull(data, "data must not be null");
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
      ensureOpen();
      Objects.requireNonNull(dst, "dst must not be null");
      if (dst.isReadOnly()) {
        throw new IllegalArgumentException("dst must not be read-only");
      }
      if (!dst.hasRemaining()) {
        return 0;
      }
      if (position >= data.length) {
        return -1;
      }
      int available = data.length - (int) position;
      int toRead = Math.min(dst.remaining(), available);
      dst.put(data, (int) position, toRead);
      position += toRead;
      return toRead;
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
      ensureOpen();
      throw new NonWritableChannelException();
    }

    @Override
    public long position() throws IOException {
      ensureOpen();
      return position;
    }

    @Override
    public SeekableByteChannel position(long newPosition) throws IOException {
      ensureOpen();
      if (newPosition < 0) {
        throw new IllegalArgumentException("Position must be non-negative: " + newPosition);
      }
      this.position = newPosition;
      return this;
    }

    @Override
    public long size() throws IOException {
      ensureOpen();
      return data.length;
    }

    @Override
    public SeekableByteChannel truncate(long size) throws IOException {
      ensureOpen();
      throw new NonWritableChannelException();
    }

    @Override
    public boolean isOpen() {
      return open;
    }

    @Override
    public void close() {
      open = false;
    }

    private void ensureOpen() throws ClosedChannelException {
      if (!open) {
        throw new ClosedChannelException();
      }
    }
  }
}
