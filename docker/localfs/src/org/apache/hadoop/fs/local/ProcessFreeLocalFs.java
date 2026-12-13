package org.apache.hadoop.fs.local;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFs;
import org.apache.hadoop.fs.DelegateToFileSystem;
import org.apache.hadoop.fs.FsConstants;
import org.apache.hadoop.fs.FsServerDefaults;
import org.apache.hadoop.fs.Path;

/**
 * Drop-in replacement for Hadoop's default {@code file://} AbstractFileSystem ({@link
 * LocalFs}: checksummed, used through {@code FileContext}, e.g. by Spark's streaming
 * checkpoint file manager) backed by {@link ProcessFreeLocalFileSystem}. Configure with
 * {@code fs.AbstractFileSystem.file.impl}.
 */
public class ProcessFreeLocalFs extends ChecksumFs {
  public ProcessFreeLocalFs(final URI uri, final Configuration conf)
      throws IOException, URISyntaxException {
    super(new Raw(uri, conf));
  }

  /** Same as Hadoop's {@code RawLocalFs}, delegating to the process-free FileSystem. */
  static final class Raw extends DelegateToFileSystem {
    Raw(final URI uri, final Configuration conf) throws IOException, URISyntaxException {
      super(uri, new ProcessFreeLocalFileSystem(), conf, FsConstants.LOCAL_FS_URI.getScheme(),
          false);
    }

    @Override
    public int getUriDefaultPort() {
      return -1;
    }

    @Override
    public FsServerDefaults getServerDefaults(final Path f) throws IOException {
      return LocalConfigKeys.getServerDefaults();
    }

    @Override
    @Deprecated
    public FsServerDefaults getServerDefaults() throws IOException {
      return LocalConfigKeys.getServerDefaults();
    }

    @Override
    public boolean isValidName(String src) {
      return true;
    }
  }
}
