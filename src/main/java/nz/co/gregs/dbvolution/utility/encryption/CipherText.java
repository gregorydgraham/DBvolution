/*
 * Copyright 2019 Gregory Graham.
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
package nz.co.gregs.dbvolution.utility.encryption;

import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import nz.co.gregs.dbvolution.exceptions.UnableToDecryptInput;
import nz.co.gregs.dbvolution.exceptions.CannotEncryptInputException;

/**
 * CipherText is the encrypted version of a plaintext secret.
 *
 * <p>
 * CipherText can be created using {@link #encrypt(nz.co.gregs.dbvolution.utility.encryption.Passphrase, java.lang.String)
 * } with a plaintext secret or {@link #of(java.lang.String) } with an encrypted ciphertext String.</p>
 *
 * <p>
 * CipherText exists to encrypt and decrypt plaintext secrets easily and to provide clarity within the API.</p>
 *
 * @author gregorygraham
 */
public class CipherText {

  public static List<Encryption> KNOWN_ENCRYPTIONS = List.of(
          new Encryption_BASE64_AES_GCM_NoPadding(),
          new Encryption_BASE64_AES_CBC_PKCS5Padding()
  );

  private final String ciphertext;
  private Encryption encryptedBy;

  private CipherText(String cipherText) {
    this.ciphertext = cipherText;
  }

  CipherText(Encryption encryptor, String cipherText) {
    this.ciphertext = cipherText;
    this.encryptedBy = encryptor;
  }

  public static CipherText fromCipherText(String cipherText) {
    return new CipherText(cipherText);
  }

  public static CipherText fromCipherText(byte[] cipherChars) {
    return new CipherText(new String(cipherChars, StandardCharsets.UTF_8));
  }

  public static CipherText of(String cipherText) {
    return fromCipherText(cipherText);
  }

  static CipherText of(Encryption encryptor, String cipherText) {
    return new CipherText(encryptor, cipherText);
  }

  public static CipherText encrypt(Passphrase passPhrase, String plainText) throws CannotEncryptInputException {
    for (Encryption encryption : KNOWN_ENCRYPTIONS) {
      try {
        CipherText encrypted = encryption.encrypt(passPhrase, plainText);
        return encrypted;
      } catch (CannotEncryptInputException cannot) {
      }
    }
    return EncryptionInternal.get().encrypt(passPhrase, plainText);
  }

  public String decrypt(Passphrase passPhrase) throws UnableToDecryptInput {
    if (encryptedBy != null) {
      return encryptedBy.decrypt(passPhrase, this);
    } else {
      for (Encryption encryption : KNOWN_ENCRYPTIONS) {
        try {
          String plainText = encryption.decrypt(passPhrase, this);
          return plainText;
        } catch (UnableToDecryptInput cannot) {
        }
      }
    }
    return EncryptionInternal.get().decrypt(passPhrase, this);
  }

  public boolean isEmpty() {
    return ciphertext.isEmpty();
  }

  @Override
  public String toString() {
    return ciphertext;
  }

  public String getCipherText() {
    return ciphertext;
  }

  public byte[] getBytes() {
    return ciphertext.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public boolean equals(Object obj) {
    if (obj instanceof CipherText) {
      return this.toString().equals(obj.toString());
    }
    return super.equals(obj);
  }

  @Override
  public int hashCode() {
    int hash = 3;
    hash = 59 * hash + Objects.hashCode(this.ciphertext);
    return hash;
  }

  public void addEncryptionMethod(Encryption newEncryptionMethod) {
    KNOWN_ENCRYPTIONS.add(newEncryptionMethod);
  }

  public boolean removeEncryptionMethod(Encryption oldEncryptionMethod) {
    Iterator<Encryption> encryptions = KNOWN_ENCRYPTIONS.iterator();
    for (; encryptions.hasNext();) {
      Encryption next = encryptions.next();
      if (next == oldEncryptionMethod) {
        KNOWN_ENCRYPTIONS.remove(next);
        return true;
      }
    }
    return false;
  }

}
