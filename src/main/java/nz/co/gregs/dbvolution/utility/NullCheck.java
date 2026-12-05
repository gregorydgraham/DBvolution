/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package nz.co.gregs.dbvolution.utility;

import java.util.function.Function;

/**
 *
 * @author greg
 */
public class NullCheck {
  
  private NullCheck(){}
  
  public static <T extends Object, R> R of(T checkThis, Function<T, R> doThisIfNotNull){
    if (checkThis==null){
      return null;
    }else{
      return doThisIfNotNull.apply(checkThis);
    }
  }
  
}
