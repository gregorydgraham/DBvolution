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
 * @author greg
 */
public class TemporaryDirectory {

  private static final System.Logger LOGGER = System.getLogger(TemporaryDirectory.class.getName());

  private TemporaryDirectory() {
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
    IOException lastException = null;
    LoopVariable loopVar = LoopVariable.withMaxAttempts(10);
    while (loopVar.isNeeded()) {
      try {
        tempDirectory = Files.createTempDirectory(prefix + "-");// cTD() adds a numerical suffix
        loopVar.done();
      } catch (IOException ex) {
        LOGGER.log(System.Logger.Level.WARNING, (String) null, ex);
        lastException = ex;
      }
    }
    if (tempDirectory == null && lastException != null) {
      throw lastException;
    } else if (tempDirectory == null) {
      throw new IOException("Failed to create TemporaryDirectory but did not provide a reason");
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

}
