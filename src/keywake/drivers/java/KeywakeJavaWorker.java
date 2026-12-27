import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.common.utils.Utils;

/**
 * Persistent stdin/stdout worker around the real Apache Kafka Java client.
 *
 * Protocol (one request per line, space separated):
 *   INFO
 *     -> "java.default <java.version> kafka-clients <version>"
 *   H <token>
 *     -> signed 32-bit Utils.murmur2(key) as decimal, or "N" for a null key
 *   P java.default <partitions> <token> [<token> ...]
 *     -> space separated partitions, "R" where routing is nondeterministic
 *
 * Token encoding: "N" = null key, "E" = zero-length non-null key, otherwise
 * lowercase hex bytes. For a non-null key, partition routing is delegated to
 * BuiltInPartitioner.partitionForKey, the exact call DefaultPartitioner makes
 * for keyed records. A null key is sticky-partitioned by the Java producer
 * (nondeterministic across batches), so it maps to "R".
 */
public final class KeywakeJavaWorker {
    private static byte[] decode(String tok) {
        if (tok.equals("N")) {
            return null;
        }
        if (tok.equals("E")) {
            return new byte[0];
        }
        if ((tok.length() & 1) != 0) {
            throw new IllegalArgumentException("odd hex length");
        }
        byte[] out = new byte[tok.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(tok.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    public static void main(String[] args) throws Exception {
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        PrintWriter out = new PrintWriter(
            new BufferedWriter(new OutputStreamWriter(System.out, StandardCharsets.UTF_8)));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split(" ");
            try {
                switch (parts[0]) {
                    case "INFO":
                        out.println("java.default " + System.getProperty("java.version")
                            + " kafka-clients " + AppInfoParser.getVersion());
                        break;
                    case "H": {
                        byte[] key = decode(parts[1]);
                        if (key == null) {
                            out.println("N");
                        } else {
                            out.println(Utils.murmur2(key));
                        }
                        break;
                    }
                    case "P": {
                        if (!parts[1].equals("java.default")) {
                            throw new IllegalArgumentException("unknown impl " + parts[1]);
                        }
                        int n = Integer.parseInt(parts[2]);
                        if (n < 1) {
                            throw new IllegalArgumentException("partitions must be >= 1");
                        }
                        StringBuilder sb = new StringBuilder();
                        for (int i = 3; i < parts.length; i++) {
                            if (i > 3) {
                                sb.append(' ');
                            }
                            byte[] key = decode(parts[i]);
                            if (key == null) {
                                // DefaultPartitioner uses StickyPartitionCache for null keys.
                                sb.append('R');
                            } else {
                                sb.append(BuiltInPartitioner.partitionForKey(key, n));
                            }
                        }
                        out.println(sb);
                        break;
                    }
                    default:
                        throw new IllegalArgumentException("unknown command " + parts[0]);
                }
            } catch (RuntimeException e) {
                out.println("ERR " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
            out.flush();
        }
    }
}
