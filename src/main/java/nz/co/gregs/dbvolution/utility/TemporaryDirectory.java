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
 *
 * @author greg
 */
public class TemporaryDirectory {

  private static final System.Logger LOGGER = System.getLogger(TemporaryDirectory.class.getName());

  private TemporaryDirectory() {
  }

  public static Path get(String prefix) throws IOException {
    Path tempDirectory = null;
    IOException lastException = null;
    LoopVariable loopVar = LoopVariable.withMaxAttempts(10);
    while (loopVar.isNeeded()) {
      try {
        tempDirectory = Files.createTempDirectory(prefix+"-");
        loopVar.done();
      } catch (IOException ex) {
        LOGGER.log(System.Logger.Level.WARNING, (String) null, ex);
        lastException = ex;
      }
    }
    if (tempDirectory == null && lastException != null) {
      throw lastException;
    }else if(tempDirectory==null){
      throw new IOException("Failed to create TemporaryDirectory but did not provide a reason");
    }
//    LOGGER.log(System.Logger.Level.INFO, "TEMPDIR: "+tempDirectory.toString());
    return tempDirectory;
  }

  public static Path get() throws IOException {
    return TemporaryDirectory.get("nz.co.gregs.dbvolution");
  }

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
