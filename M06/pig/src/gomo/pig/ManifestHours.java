package gomo.pig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.pig.EvalFunc;
import org.apache.pig.data.BagFactory;
import org.apache.pig.data.DataBag;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/** Decode the scope from the exact manifest bytes selected by Plan Analytics. */
public final class ManifestHours extends EvalFunc<DataBag> {
    private static final Pattern DAY = Pattern.compile("\"date_madrid\":\"(\\d{4}-\\d{2}-\\d{2})\"");
    private static final Pattern HOURS = Pattern.compile("\"included_hours\":\"((?:[01]\\d|2[0-3])(?:,(?:[01]\\d|2[0-3]))*)\"");

    @Override
    public DataBag exec(Tuple input) throws IOException {
        String manifest = (String) input.get(0);
        String expected = (String) input.get(1);
        String version = hash(manifest + "\n");
        Matcher day = DAY.matcher(manifest);
        Matcher hours = HOURS.matcher(manifest);
        if (!version.equals(expected) || !day.find() || !hours.find()) {
            throw new IOException("Pig analytics manifest does not match the selected scope and version");
        }
        DataBag scope = BagFactory.getInstance().newDefaultBag();
        for (String hour : hours.group(1).split(",")) {
            scope.add(TupleFactory.getInstance().newTuple(Arrays.asList(hour, day.group(1), version)));
        }
        return scope;
    }

    private static String hash(String text) throws IOException {
        try {
            byte[] bytes = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder result = new StringBuilder();
            for (byte value : bytes) {
                result.append(String.format("%02x", value & 0xff));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException error) {
            throw new IOException(error);
        }
    }
}
