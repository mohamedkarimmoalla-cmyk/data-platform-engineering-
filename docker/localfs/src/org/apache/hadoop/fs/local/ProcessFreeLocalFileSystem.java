package org.apache.hadoop.fs.local;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import java.util.Set;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * {@link RawLocalFileSystem} without shell commands.
 *
 * <p>Without the Hadoop native library, {@code RawLocalFileSystem} forks a process
 * ({@code chmod}, {@code readlink}, {@code ls}) for every permission change, link check and
 * permission lookup, i.e. for nearly every file Spark checkpoints, state stores and the
 * Delta log create or rename. In a streaming driver that runs several such operations per
 * micro-batch on the stream-execution thread this was measured at ~12 process spawns per
 * second. This class performs the same operations through {@code java.nio} system calls.
 * Behaviour (paths, permissions, owners, errors) is otherwise unchanged.
 */
public class ProcessFreeLocalFileSystem extends RawLocalFileSystem {

  private static final PosixFilePermission[] BITS = {
    PosixFilePermission.OTHERS_EXECUTE, PosixFilePermission.OTHERS_WRITE,
    PosixFilePermission.OTHERS_READ, PosixFilePermission.GROUP_EXECUTE,
    PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_READ,
    PosixFilePermission.OWNER_EXECUTE, PosixFilePermission.OWNER_WRITE,
    PosixFilePermission.OWNER_READ,
  };

  static Set<PosixFilePermission> toPosix(FsPermission permission) {
    short mode = permission.toShort();
    Set<PosixFilePermission> result = EnumSet.noneOf(PosixFilePermission.class);
    for (int i = 0; i < BITS.length; i++) {
      if ((mode & (1 << i)) != 0) {
        result.add(BITS[i]);
      }
    }
    return result;
  }

  static FsPermission fromPosix(Set<PosixFilePermission> perms) {
    short mode = 0;
    for (int i = 0; i < BITS.length; i++) {
      if (perms.contains(BITS[i])) {
        mode |= (short) (1 << i);
      }
    }
    return new FsPermission(mode);
  }

  @Override
  public void setPermission(Path p, FsPermission permission) throws IOException {
    java.nio.file.Path path = pathToFile(p).toPath();
    try {
      Files.setPosixFilePermissions(path, toPosix(permission));
    } catch (NoSuchFileException e) {
      throw new FileNotFoundException("File " + p + " does not exist");
    }
  }

  @Override
  public FileStatus getFileStatus(Path f) throws IOException {
    return status(f, true);
  }

  @Override
  public FileStatus getFileLinkStatus(Path f) throws IOException {
    File file = pathToFile(f);
    if (Files.isSymbolicLink(file.toPath())) {
      return super.getFileLinkStatus(f);  // rare: keep Hadoop's exact symlink semantics
    }
    return status(f, true);
  }

  private FileStatus status(Path f, boolean follow) throws IOException {
    File file = pathToFile(f);
    PosixFileAttributes attrs;
    try {
      attrs = follow
          ? Files.readAttributes(file.toPath(), PosixFileAttributes.class)
          : Files.readAttributes(file.toPath(), PosixFileAttributes.class,
              LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException e) {
      throw new FileNotFoundException("File " + f + " does not exist");
    }
    return new FileStatus(
        attrs.isDirectory() ? 0L : attrs.size(),
        attrs.isDirectory(),
        1,
        getDefaultBlockSize(f),
        attrs.lastModifiedTime().toMillis(),
        attrs.lastAccessTime().toMillis(),
        fromPosix(attrs.permissions()),
        attrs.owner().getName(),
        attrs.group().getName(),
        f.makeQualified(getUri(), getWorkingDirectory()));
  }
}
