/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package nz.co.gregs.dbvolution.utility.encryption;

import java.io.FileInputStream;
import java.io.IOException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.NoSuchProviderException;
import java.security.PrivateKey;
import java.security.Security;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Collection;
import nz.co.gregs.dbvolution.exceptions.CannotEncryptInputException;
import nz.co.gregs.dbvolution.exceptions.UnableToDecryptInput;
import org.bouncycastle.cms.CMSAlgorithm;
import org.bouncycastle.cms.CMSEnvelopedData;
import org.bouncycastle.cms.CMSEnvelopedDataGenerator;
import org.bouncycastle.cms.CMSException;
import org.bouncycastle.cms.CMSProcessableByteArray;
import org.bouncycastle.cms.CMSTypedData;
import org.bouncycastle.cms.KeyTransRecipientInformation;
import org.bouncycastle.cms.RecipientInformation;
import org.bouncycastle.cms.jcajce.JceCMSContentEncryptorBuilder;
import org.bouncycastle.cms.jcajce.JceKeyTransEnvelopedRecipient;
import org.bouncycastle.cms.jcajce.JceKeyTransRecipient;
import org.bouncycastle.cms.jcajce.JceKeyTransRecipientInfoGenerator;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.OutputEncryptor;

/**
 *
 * @author greg
 */
public class Encryption_ML_KEM implements Encryption {

  private X509Certificate certificate;
  private PrivateKey key;

  public Encryption_ML_KEM() throws CannotEncryptInputException {
    setUp("yada", "yada", "yada", "yada", "yada");
  }

  private void setUp(String certificateFileName, String keystorePassphraseText, String keyPassphraseText, String keystoreFileName, String keyName) throws CannotEncryptInputException {
    try {
      Security.setProperty("crypto.policy", "unlimited");
      Security.addProvider(new BouncyCastleProvider());
      CertificateFactory certFactory = CertificateFactory
              .getInstance("X.509", "BC");

      certificate = (X509Certificate) certFactory
              .generateCertificate(new FileInputStream(certificateFileName));

      char[] keystorePassword = keystorePassphraseText.toCharArray();
      char[] keyPassword = keyPassphraseText.toCharArray();

      KeyStore keystore = KeyStore.getInstance("PKCS12");
      keystore.load(new FileInputStream(keystoreFileName), keystorePassword);
      key = (PrivateKey) keystore.getKey(keyName, keyPassword);
    } catch (CertificateException | NoSuchProviderException | KeyStoreException | IOException | NoSuchAlgorithmException | UnrecoverableKeyException ex) {
      throw new CannotEncryptInputException(ex);
    }
  }

  public byte[] encryptData(byte[] data)
          throws CertificateEncodingException, CMSException, IOException {
    byte[] encryptedData = null;
    if (null != data && null != certificate) {
      CMSEnvelopedDataGenerator cmsEnvelopedDataGenerator
              = new CMSEnvelopedDataGenerator();

      JceKeyTransRecipientInfoGenerator jceKey
              = new JceKeyTransRecipientInfoGenerator(certificate);
      cmsEnvelopedDataGenerator.addRecipientInfoGenerator(jceKey);
      CMSTypedData msg = new CMSProcessableByteArray(data);
      OutputEncryptor encryptor
              = new JceCMSContentEncryptorBuilder(CMSAlgorithm.AES128_CBC)
                      .setProvider("BC").build();
      CMSEnvelopedData cmsEnvelopedData = cmsEnvelopedDataGenerator
              .generate(msg, encryptor);
      encryptedData = cmsEnvelopedData.getEncoded();
    }
    return encryptedData;
  }

  public static byte[] decryptData(
          byte[] encryptedData,
          PrivateKey decryptionKey)
          throws CMSException {

    byte[] decryptedData = null;
    if (null != encryptedData && null != decryptionKey) {
      CMSEnvelopedData envelopedData = new CMSEnvelopedData(encryptedData);

      Collection<RecipientInformation> recipients = envelopedData.getRecipientInfos().getRecipients();
      KeyTransRecipientInformation firstRecipient = (KeyTransRecipientInformation) recipients.iterator().next();
      JceKeyTransRecipient recipient = new JceKeyTransEnvelopedRecipient(decryptionKey);

      return firstRecipient.getContent(recipient);
    }
    return decryptedData;
  }

  @Override
  public String decrypt(Passphrase passphrase, CipherText encryptedString) throws UnableToDecryptInput {
    return "";
  }

  @Override
  public CipherText encrypt(Passphrase passphrase, String plainText) throws CannotEncryptInputException {
    return CipherText.of("");
  }

}
