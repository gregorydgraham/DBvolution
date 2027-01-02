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
package nz.co.gregs.dbvolution.internal.datatypes;

import java.time.Duration;
import java.time.LocalDateTime;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 *
 * @author greg
 */
public class DurationImplTest {
  
  public DurationImplTest() {
  }

  /**
   * Test of getZeroDurationString method, of class DurationImpl.
   */
  @Test
  public void testGetZeroDurationString() {
    System.out.println("getZeroDurationString");
    String expResult = "";
    String result = DurationImpl.getZeroDurationString();
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of repeatFromTwoDates method, of class DurationImpl.
   */
  @Test
  public void testRepeatFromTwoDates() {
    System.out.println("repeatFromTwoDates");
    LocalDateTime original = null;
    LocalDateTime compareTo = null;
    String expResult = "";
    String result = DurationImpl.durationFromTwoDates(original, compareTo);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getDurationString method, of class DurationImpl.
   */
  @Test
  public void testGetDurationString() {
    System.out.println("getDurationString");
    Duration interval = null;
    String expResult = "";
    String result = DurationImpl.getDurationString(interval);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of isEqualTo method, of class DurationImpl.
   */
  @Test
  public void testIsEqualTo() {
    System.out.println("isEqualTo");
    String original = "";
    String compareTo = "";
    boolean expResult = false;
    boolean result = DurationImpl.isEqualTo(original, compareTo);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of isGreaterThan method, of class DurationImpl.
   */
  @Test
  public void testIsGreaterThan() {
    System.out.println("isGreaterThan");
    String original = "";
    String compareTo = "";
    boolean expResult = false;
    boolean result = DurationImpl.isGreaterThan(original, compareTo);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of isLessThan method, of class DurationImpl.
   */
  @Test
  public void testIsLessThan() {
    System.out.println("isLessThan");
    String original = "";
    String compareTo = "";
    boolean expResult = false;
    boolean result = DurationImpl.isLessThan(original, compareTo);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of compareDurationStrings method, of class DurationImpl.
   */
  @Test
  public void testCompareDurationStrings() {
    System.out.println("compareDurationStrings");
    String original = "";
    String compareTo = "";
    Integer expResult = null;
    Integer result = DurationImpl.compareDurationStrings(original, compareTo);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of addDateAndDurationString method, of class DurationImpl.
   */
  @Test
  public void testAddDateAndDurationString() {
    System.out.println("addDateAndDurationString");
    LocalDateTime original = null;
    String intervalStr = "";
    LocalDateTime expResult = null;
    LocalDateTime result = DurationImpl.addDateAndDurationString(original, intervalStr);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of subtractDateAndDurationString method, of class DurationImpl.
   */
  @Test
  public void testSubtractDateAndDurationString() {
    System.out.println("subtractDateAndDurationString");
    LocalDateTime original = null;
    String intervalInput = "";
    LocalDateTime expResult = null;
    LocalDateTime result = DurationImpl.subtractDateAndDurationString(original, intervalInput);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of parseDurationFromGetString method, of class DurationImpl.
   */
  @Test
  public void testParseDurationFromGetString() {
    System.out.println("parseDurationFromGetString");
    String intervalStr = "";
    Duration expResult = null;
    Duration result = DurationImpl.parseDurationFromGetString(intervalStr);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getNanoPart method, of class DurationImpl.
   */
  @Test
  public void testGetNanoPart() {
    System.out.println("getNanoPart");
    String intervalStr = "";
    Integer expResult = null;
    Integer result = DurationImpl.getNanoPart(intervalStr);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getSecondPart method, of class DurationImpl.
   */
  @Test
  public void testGetSecondPart() {
    System.out.println("getSecondPart");
    String intervalStr = "";
    Integer expResult = null;
    Integer result = DurationImpl.getSecondPart(intervalStr);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getMinutePart method, of class DurationImpl.
   */
  @Test
  public void testGetMinutePart() {
    System.out.println("getMinutePart");
    String intervalStr = "";
    Integer expResult = null;
    Integer result = DurationImpl.getMinutePart(intervalStr);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getHourPart method, of class DurationImpl.
   */
  @Test
  public void testGetHourPart() {
    System.out.println("getHourPart");
    String input = "";
    Integer expResult = null;
    Integer result = DurationImpl.getHourPart(input);
    assertEquals(expResult, result);
    // TODO review the generated test code and remove the default call to fail.
    fail("The test case is a prototype.");
  }

  /**
   * Test of getDurationFormatFromInterval method, of class DurationImpl.
   */
  @Test
  public void testGetDurationFormatFromInterval() {
    String intervalStr = "interval 0 0:0:0.0 DAY to SECOND";
    String expResult = "PT0S";
    String result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 1 2:3:4.5 DAY to SECOND";
    expResult = "PT26H3M4.5S";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);
    
    intervalStr = "interval 2:3:4.5 Hour to SECOND";
    expResult = "PT2H3M4.5S";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);
    
    intervalStr = "InTErvaL 3:4.5 Minute TO second";
    expResult = "PT3M4.5S";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);
    
    intervalStr = "InTErvaL 4.5 second";
    expResult = "PT4.5S";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 1 2:3 DAY to MINUte";
    expResult = "PT26H3M";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 1 2 DAY to HOuR";
    expResult = "PT26H";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 1 DAY";
    expResult = "PT24H";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 2 HOUR";
    expResult = "PT2H";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 3 MINUTE";
    expResult = "PT3M";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);

    intervalStr = "interval 2:3 hour to MINUTE";
    expResult = "PT2H3M";
    result = DurationImpl.getDurationFromInterval(intervalStr).toString();
    assertEquals(expResult, result);
  }
  
}
