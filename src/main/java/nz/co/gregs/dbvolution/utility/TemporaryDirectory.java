/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package nz.co.gregs.dbvolution.utility;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import nz.co.gregs.looper.LoopVariable;

/**
 * A utility to create and delete a temporary directory.
 *
 * <p>
 * Use {@link #get()} or {@link #get(java.lang.String)} to create the temporary directory</p>
 * <p>
 * In a finally block, use {@link #delete(java.nio.file.Path) } to remove it.</p>
 *
 * <p>
 * Use {@link #getTempDir(java.lang.String) } to get a auto-close temporary directory that works with
 * try-with-resources</p>
 *
 * @author greg
 */
public class TemporaryDirectory {

  private static final System.Logger LOGGER = System.getLogger(TemporaryDirectory.class.getName());

  private TemporaryDirectory() {
  }

  /**
   * Creates and auto-close temporary directory for use with try-with-resources.
   *
   * @param prefix
   * @return a temporary directory that will be deleted after the try block closes.
   * @throws IOException
   */
  public static TemporaryDirectory.TempDir getTempDir(String prefix) throws IOException {
    Path path = TemporaryDirectory.get(prefix);
    return new TempDir(path);
  }

  /**
   * Creates and auto-close temporary directory for use with try-with-resources.
   *
   * @return a temporary directory that will be deleted after the try block closes.
   * @throws java.io.IOException
   */
  public static TemporaryDirectory.TempDir getTempDir() throws IOException {
    return getTempDir("");
  }

  /**
   * Creates a new temporary directory with the prefix and the standard numerical suffix.
   *
   * <p>
   * the directory name will be where the OS puts temp dirs and will be named "prefix-number".</p>
   *
   * <p>
   * You will need to call {@link TemporaryDirectory#delete(java.nio.file.Path) } to remove the directory and it's
   * contents after you've finished.</p>
   *
   * @param prefix the prefix you wish to prepend the directory name with.
   * @return the path to the temporary directory
   * @throws IOException
   */
  public static Path get(String prefix) throws IOException {
    Path tempDirectory = null;
    LoopVariable loopVar = LoopVariable.withMaxAttempts(10);
    while (loopVar.isNeeded()) {
      try {
        loopVar.attempt();
        tempDirectory = Files.createTempDirectory(prefix + "-");// cTD() adds a numerical suffix
        loopVar.done();
      } catch (IOException ex) {
        LOGGER.log(System.Logger.Level.WARNING, (String) null, ex);
        loopVar.failedWithException(ex);
      }
    }
    if (tempDirectory == null && loopVar.getLastException() != null) {
      throw new IOException(loopVar.getLastException());
    } else if (tempDirectory == null) {
      throw new IOException("Failed to create TemporaryDirectory but cannot provide a reason");
    }
    return tempDirectory;
  }

  /**
   * Creates a new temporary directory with the prefix "nz.co.gregs.dbvolution" and the standard numerical suffix.
   *
   * <p>
   * the directory name will be where the OS puts temp dirs and will be named "nz.co.gregs.dbvolution-number".</p>
   *
   * <p>
   * You will need to call {@link TemporaryDirectory#delete(java.nio.file.Path) } to remove the directory and it's
   * contents after you've finished.</p>
   *
   * @return the path to the temporary directory
   * @throws IOException
   */
  public static Path get() throws IOException {
    return TemporaryDirectory.get("nz.co.gregs.dbvolution");
  }

  /**
   * The method to remove the temporary directory and it's contents after you've finished with it.
   *
   * @param tempDirectory the path provided by {@link #get(java.lang.String) or {@link #get()}
   */
  public static void delete(Path tempDirectory) {
    if (tempDirectory != null) {
      try {
        File tempDirFile = tempDirectory.toFile();
        deleteFilesInDirectory(tempDirFile);
        Files.deleteIfExists(tempDirectory);
      } catch (IOException ex) {
        LOGGER.log(System.Logger.Level.ERROR, (String) null, ex);
      }
    }
  }

  private static void deleteFilesInDirectory(File subDirectory) {
    String[] entries = subDirectory.list();
    for (String fileInDirectory : entries) {
      File currentFile = new File(subDirectory.getPath(), fileInDirectory);
      if (currentFile.isDirectory()) {
        deleteFilesInDirectory(currentFile);
      }
      currentFile.delete();
    }
    subDirectory.delete();
  }

  public static final class TempDir implements AutoCloseable {

    private final Path path;

    private TempDir(Path path) {
      this.path = path;
    }

    @Override
    public void close() {
      TemporaryDirectory.delete(path);
    }

    public File toFile() {
      return path.toFile();
    }

    public Path toPath() {
      return path;
    }

    public Path toAbsolutePath() {
      return path.toAbsolutePath();
    }
  }

}
