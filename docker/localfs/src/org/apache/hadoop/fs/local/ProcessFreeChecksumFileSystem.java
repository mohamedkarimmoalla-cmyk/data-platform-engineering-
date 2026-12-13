package org.apache.hadoop.fs.local;

import org.apache.hadoop.fs.LocalFileSystem;

/**
 * Drop-in replacement for Hadoop's default {@code file://} FileSystem ({@link
 * LocalFileSystem}: checksummed local files) backed by {@link ProcessFreeLocalFileSystem}.
 * Configure with {@code fs.file.impl}.
 */
public class ProcessFreeChecksumFileSystem extends LocalFileSystem {
  public ProcessFreeChecksumFileSystem() {
    super(new ProcessFreeLocalFileSystem());
  }
}
