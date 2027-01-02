/*
 * Copyright 2020 Gregory Graham.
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
package nz.co.gregs.dbvolution.utility.comparators;

import java.util.Comparator;
import java.time.Period;

/**
 *
 * @author gregorygraham
 */
public class PeriodComparator implements Comparator<Period> {

  private final static PeriodComparator instance = new PeriodComparator();

  private PeriodComparator() {
  }

  public static PeriodComparator getInstance() {
    return instance;
  }

  @Override
  public int compare(Period o1, Period o2) {
    var no1 = o1.normalized();
    var no2 = o2.normalized();

    var comp = no1.minus(no2);
    if (comp.getYears() == 0) {
      if (comp.getMonths() == 0) {
        if (comp.getDays() == 0) {
          return 0;
        } else {
          return Integer.signum(comp.getDays());
        }
      } else {
        return Integer.signum(comp.getMonths());
      }
    } else {
      return Integer.signum(comp.getYears());
    }
  }
}
