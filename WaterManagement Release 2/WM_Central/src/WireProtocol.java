import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * Protocolo de tramas para el socket CENTRAL<->monitor WS y monitor<->motor WS.
 * Cada trama es STX + DATA UTF-8 + ETX + LRC; LRC es XOR de los bytes DATA.
 * ENQ/ACK/NACK/EOT se transmiten como bytes de control individuales, no como texto.
 *
 * Release 2: incluye cifrado simétrico autenticado AES-256-GCM sobre el campo DATA
 * (formato "ENC#<iv_base64url>#<ciphertext_base64url>") para proteger el canal contra
 * ataques MITM, garantizando confidencialidad e integridad con una clave única por WS.
 */
public final class WireProtocol {
    public static final int ENQ = 0x05;
    public static final int ACK = 0x06;
    public static final int NACK = 0x15;
    public static final int STX = 0x02;
    public static final int ETX = 0x03;
    public static final int EOT = 0x04;

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;

    private WireProtocol() { }

    public static void enviarControl(OutputStream out, int control) throws IOException {
        if (control != ENQ && control != ACK && control != NACK && control != EOT) {
            throw new IllegalArgumentException("Byte de control no válido: " + control);
        }
        synchronized (out) {
            out.write(control);
            out.flush();
        }
    }

    public static void enviarTrama(OutputStream out, String data) throws IOException {
        if (data == null || data.indexOf((char) STX) >= 0 || data.indexOf((char) ETX) >= 0) {
            throw new IllegalArgumentException("Mensaje nulo o con caracteres STX/ETX reservados");
        }
        byte[] payload = data.getBytes(StandardCharsets.UTF_8);
        int lrc = xor(payload);
        synchronized (out) {
            out.write(STX);
            out.write(payload);
            out.write(ETX);
            out.write(lrc);
            out.flush();
        }
    }

    /** Envía una trama cuyo contenido DATA va cifrado con AES-256-GCM. */
    public static void enviarTramaCifrada(OutputStream out, String data, String claveBase64) throws IOException {
        enviarTrama(out, cifrar(data, claveBase64));
    }

    /** Lee una trama completa; el primer byte de la trama todavía está por leer. */
    public static String leerTrama(InputStream in) throws IOException {
        int first = in.read();
        if (first < 0) throw new EOFException("Socket cerrado mientras se esperaba STX");
        if (first != STX) throw new IOException("Se esperaba STX; recibido " + first);
        return leerTramaTrasStx(in);
    }

    /** Lee DATA, ETX y LRC; el llamador ya ha consumido STX. */
    public static String leerTramaTrasStx(InputStream in) throws IOException {
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        int value;
        while ((value = in.read()) != ETX) {
            if (value < 0) throw new EOFException("Socket cerrado antes de ETX");
            data.write(value);
            if (data.size() > 1024 * 1024) throw new IOException("Trama mayor que 1 MiB; se rechaza");
        }
        int receivedLrc = in.read();
        if (receivedLrc < 0) throw new EOFException("Socket cerrado antes de LRC");
        byte[] payload = data.toByteArray();
        int calculated = xor(payload);
        if ((receivedLrc & 0xFF) != calculated) {
            throw new BadLrcException("LRC incorrecto: recibido=" + receivedLrc + ", calculado=" + calculated);
        }
        return new String(payload, StandardCharsets.UTF_8);
    }

    // ------------------------------------------------------------ Cifrado simétrico AES-256-GCM

    /** Genera una clave simétrica aleatoria de 256 bits codificada en Base64URL. */
    public static String generarClaveSimetrica() {
        byte[] key = new byte[32];
        RANDOM.nextBytes(key);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(key);
    }

    /** Calcula el hash SHA-256 en hexadecimal minúsculas de una cadena. */
    public static String sha256Hex(String valor) throws IOException {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(valor.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) sb.append(String.format("%02x", b & 0xFF));
            return sb.toString();
        } catch (Exception e) {
            throw new IOException("Error calculando SHA-256: " + e.getMessage(), e);
        }
    }

    /** Convierte un hash SHA-256 hexadecimal (64 caracteres) en una clave AES-256 Base64URL. */
    public static String claveDesdeHexSha256(String hexSha256) throws IOException {
        if (hexSha256 == null || hexSha256.trim().length() != 64) {
            throw new IOException("Hash SHA-256 inválido para derivar clave");
        }
        String limpio = hexSha256.trim();
        byte[] bytes = new byte[32];
        for (int i = 0; i < 32; i++) {
            int hi = Character.digit(limpio.charAt(i * 2), 16);
            int lo = Character.digit(limpio.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) throw new IOException("Carácter no hexadecimal en hash SHA-256");
            bytes[i] = (byte) ((hi << 4) + lo);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static boolean esTramaCifrada(String trama) {
        return trama != null && trama.startsWith("ENC#");
    }

    /** Cifra un texto con AES-256-GCM y devuelve "ENC#<iv>#<ciphertext>". */
    public static String cifrar(String textoPlano, String claveBase64) throws IOException {
        if (textoPlano == null) throw new IOException("No se puede cifrar un mensaje nulo");
        if (claveBase64 == null || claveBase64.trim().isEmpty()) {
            throw new IOException("Falta la clave simétrica para cifrar");
        }
        try {
            byte[] keyBytes = decodificarClave(claveBase64);
            byte[] iv = new byte[GCM_IV_BYTES];
            RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(keyBytes, "AES"),
                    new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] encrypted = cipher.doFinal(textoPlano.getBytes(StandardCharsets.UTF_8));
            Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
            return "ENC#" + enc.encodeToString(iv) + "#" + enc.encodeToString(encrypted);
        } catch (Exception e) {
            throw new IOException("Error cifrando trama AES-256-GCM: " + e.getMessage(), e);
        }
    }

    /** Descifra una trama con formato "ENC#<iv>#<ciphertext>" usando AES-256-GCM. */
    public static String descifrar(String tramaCifrada, String claveBase64) throws IOException {
        if (!esTramaCifrada(tramaCifrada)) {
            throw new IOException("Se esperaba una trama cifrada (ENC#...)");
        }
        if (claveBase64 == null || claveBase64.trim().isEmpty()) {
            throw new IOException("Falta la clave simétrica para descifrar");
        }
        String[] partes = tramaCifrada.split("#", -1);
        if (partes.length != 3) {
            throw new IOException("Formato de trama cifrada inválido");
        }
        try {
            byte[] keyBytes = decodificarClave(claveBase64);
            Base64.Decoder dec = Base64.getUrlDecoder();
            byte[] iv = dec.decode(partes[1]);
            byte[] ciphertext = dec.decode(partes[2]);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(keyBytes, "AES"),
                    new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] plain = cipher.doFinal(ciphertext);
            return new String(plain, StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new IOException("No se pudo descifrar la trama (clave inválida o mensaje alterado): " + e.getMessage(), e);
        }
    }

    private static byte[] decodificarClave(String claveBase64) throws Exception {
        byte[] raw = Base64.getUrlDecoder().decode(claveBase64.trim());
        if (raw.length == 32) return raw;
        return MessageDigest.getInstance("SHA-256").digest(raw);
    }

    private static int xor(byte[] bytes) {
        int value = 0;
        for (byte b : bytes) value ^= (b & 0xFF);
        return value & 0xFF;
    }

    public static final class BadLrcException extends IOException {
        public BadLrcException(String message) { super(message); }
    }
}
