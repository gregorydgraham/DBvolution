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
package nz.co.gregs.dbvolution.utility;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Quick and "easy" checks of the null and options for responses.
 *
 * @author Gregory Graham
 */
public class NullCheck {

  private NullCheck() {
  }

  public static <R> boolean isNotNull(R checkThis) {
    return checkThis != null;
  }

  public static <T> boolean isNull(T checkThis) {
    return checkThis == null;
  }

  public static <T> DoStuff<T> ifNull(T checkThis) {
    return new DoStuff<T>(isNull(checkThis), checkThis);
  }

  public static <T> DoStuff<T> ifNotNull(T checkThis) {
    return new DoStuff<T>(isNotNull(checkThis), checkThis);
  }

  public static class DoStuff<T> {

    private final boolean doIt;
    private final T reference;

    private DoStuff(boolean doIt, T checkThis) {
      this.doIt = doIt;
      this.reference = checkThis;
    }

    public void doThis(Consumer<T> consumer) {
      if (doIt) {
        consumer.accept(reference);
      }
    }

    public <R> R get(Function<T, R> supplier, Supplier<R> otherwiseThis) {
      if (doIt) {
        return supplier.apply(reference);
      }
      return otherwiseThis.get();
    }

    public T get(Supplier<T> supplier) {
      if (doIt) {
        return supplier.get();
      }
      return reference;
    }

    public T get(Function<T, T> function) {
      if(doIt){
        return function.apply(reference);
      }
      return reference;
    }
  }

}
