/*
 * Copyright 2026 Gregory Graham.
 *
 * Commercial licenses are available, please contact info@gregs.co.nz for details.
 * 
 * This work is licensed under the Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International License. 
 * To view a copy of this license, visit http://creativecommons.org/licenses/by-nc-sa/4.0/ 
 * or send a letter to Creative Commons, PO Box 1866, Mountain View, CA 94042, USA.
 * 
 * You are free to:
 *     Share - copy and redistribute the material in any medium or format
 *     Adapt - remix, transform, and build upon the material
 * 
 *     The licensor cannot revoke these freedoms as long as you follow the license terms.               
 *     Under the following terms:
 *                 
 *         Attribution - 
 *             You must give appropriate credit, provide a link to the license, and indicate if changes were made. 
 *             You may do so in any reasonable manner, but not in any way that suggests the licensor endorses you or your use.
 *         NonCommercial - 
 *             You may not use the material for commercial purposes.
 *         ShareAlike - 
 *             If you remix, transform, or build upon the material, 
 *             you must distribute your contributions under the same license as the original.
 *         No additional restrictions - 
 *             You may not apply legal terms or technological measures that legally restrict others from doing anything the 
 *             license permits.
 * 
 * Check the Creative Commons website for any details, legalese, and updates.
 */
package nz.co.gregs.dbvolution;

import nz.co.gregs.dbvolution.internal.querygraph.QueryGraphDisplay;
import nz.co.gregs.dbvolution.databases.DBDatabase;
import nz.co.gregs.dbvolution.databases.H2MemoryDB;
import nz.co.gregs.dbvolution.databases.settingsbuilders.H2MemorySettingsBuilder;
import nz.co.gregs.dbvolution.example.CarCompany;
import nz.co.gregs.dbvolution.example.CompanyLogo;
import nz.co.gregs.dbvolution.example.LinkCarCompanyAndLogo;
import nz.co.gregs.dbvolution.example.LinkCarCompanyAndLogoWithPreviousLink;
import nz.co.gregs.dbvolution.example.Marque;
import nz.co.gregs.dbvolution.utility.NullCheck;

/**
 * @author Gregory Graham
 */
public class QueryGraphVisualisationTest {

  /**
   * The QueryGraph can not be tested automatically so this class and method allows it to be tested easily.
   *
   * @param args args
   * @throws java.lang.Exception java.lang.Exception
   */
  public static void main(String[] args) throws Exception {
    DBQuery dbQuery;
    DBDatabase database = null;
    try {
      database = new H2MemoryDB(
              new H2MemorySettingsBuilder()
                      .setDatabaseName("dbvolutionTest")
                      .setUsername("")
                      .setPassword("")
      );

      //QueryGraphVisualisationTest myObject = new QueryGraphVisualisationTest();
      QueryGraphVisualisationTest.setup(database);
      final LinkCarCompanyAndLogoWithPreviousLink linkCarCompanyAndLogoWithPreviousLink = new LinkCarCompanyAndLogoWithPreviousLink();

      dbQuery = database.getDBQuery(new CarCompany(), new Marque());
      dbQuery.addOptional(new CompanyLogo(), linkCarCompanyAndLogoWithPreviousLink);

      QueryGraphDisplay queryGraph = new QueryGraphDisplay(dbQuery);
      queryGraph.displayQueryGraph();
    } finally {
      NullCheck.ifNotNull(database).doThis((t) -> tearDown(t));
    }
  }

  private static void setup(DBDatabase database) throws Exception {
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new Marque());
    database.createTable(new Marque());

    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new CarCompany());
    database.createTable(new CarCompany());

    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new CompanyLogo());
    database.createTable(new CompanyLogo());

    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new LinkCarCompanyAndLogo());
    database.createTable(new LinkCarCompanyAndLogo());

    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new LinkCarCompanyAndLogoWithPreviousLink());
    database.createTable(new LinkCarCompanyAndLogoWithPreviousLink());
  }

  private static void tearDown(DBDatabase database) {
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new LinkCarCompanyAndLogoWithPreviousLink());
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new LinkCarCompanyAndLogo());
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new CompanyLogo());
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new CarCompany());
    database.preventDroppingOfTables(false);
    database.dropTableNoExceptions(new Marque());
    database.preventDroppingOfTables(true);
  }

}
