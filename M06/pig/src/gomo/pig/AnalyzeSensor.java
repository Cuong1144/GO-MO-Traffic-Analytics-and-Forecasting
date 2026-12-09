package gomo.pig;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.pig.EvalFunc;
import org.apache.pig.data.BagFactory;
import org.apache.pig.data.DataBag;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/** Analyze one sensor's sorted 15-minute observations for a Madrid calendar day. */
public final class AnalyzeSensor extends EvalFunc<Tuple> {
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
    private static final int MINUTES_PER_SLOT = 15;
    private static final int JUMP_MIN_VEH_PER_HOUR = 1000;
    private static final int LOW_OCCUPANCY_LIMIT = 10;
    private static final int HIGH_OCCUPANCY_THRESHOLD = 25;

    @Override
    public Tuple exec(Tuple input) throws IOException {
        DataBag samples = BagFactory.getInstance().newDefaultBag();
        DataBag episodes = BagFactory.getInstance().newDefaultBag();
        Episode episode = new Episode();
        LocalDateTime previous = null;
        BigDecimal previousRate = null;
        String previousRateSource = null;
        int usableRateSlots = 0;
        int usableOccupancySlots = 0;
        int eligibleSlots = 0;
        int signalSlots = 0;

        for (Tuple observation : (DataBag) input.get(0)) {
            // Hive TIMESTAMP encodes the Madrid wall clock on an offset-neutral axis.
            long clockMillis = (Long) observation.get(1);
            LocalDateTime at = LocalDateTime.ofInstant(Instant.ofEpochMilli(clockMillis), ZoneOffset.UTC);
            String stamp = at.format(STAMP);
            if (at.getMinute() % MINUTES_PER_SLOT != 0 || at.getSecond() != 0
                    || (previous != null && !at.isAfter(previous))) {
                throw new IOException("Unexpected timestamp order or interval for sensor "
                        + observation.get(0) + " at " + stamp);
            }
            boolean adjacent = previous != null && previous.plusMinutes(MINUTES_PER_SLOT).equals(at);
            Integer rawRate = (Integer) observation.get(2);
            Integer occupancy = (Integer) observation.get(3);
            Integer speed = (Integer) observation.get(4);
            Integer speedLimit = (Integer) observation.get(5);
            String error = (String) observation.get(6);
            String interpolation = (String) observation.get(7);
            boolean rejected = "S".equals(error);
            boolean shared = observation.size() > 9;
            BigDecimal rate = shared ? (BigDecimal) observation.get(9) : decimal(rejected ? null : rawRate);
            BigDecimal selectedOccupancy = shared ? (BigDecimal) observation.get(10) : decimal(rejected ? null : occupancy);
            String rateSource = shared ? (String) observation.get(11) : null;
            String occupancySource = shared ? (String) observation.get(12) : null;
            String speedSource = shared ? (String) observation.get(13) : null;
            BigDecimal baseline = rate != null && adjacent ? previousRate : null;
            BigDecimal delta = baseline == null ? null : rate.subtract(baseline);
            Double deltaPct = delta == null || baseline.signum() == 0 ? null
                    : 100.0 * delta.doubleValue() / baseline.doubleValue();
            if (rate != null) {
                usableRateSlots++;
            }

            String level = "UNKNOWN";
            if (selectedOccupancy != null) {
                usableOccupancySlots++;
                if (selectedOccupancy.compareTo(BigDecimal.valueOf(LOW_OCCUPANCY_LIMIT)) < 0) {
                    level = "LOW";
                } else if (selectedOccupancy.compareTo(BigDecimal.valueOf(HIGH_OCCUPANCY_THRESHOLD)) < 0) {
                    level = "MODERATE";
                } else {
                    level = "HIGH";
                }
            }
            boolean originalOccupancyAndSpeed = "0".equals(interpolation) || "000".equals(interpolation)
                    || "100".equals(interpolation);
            boolean eligible = Boolean.TRUE.equals(observation.get(8)) && "N".equals(error)
                    && originalOccupancyAndSpeed && occupancy != null
                    && (!shared || ("original".equals(occupancySource) && "original".equals(speedSource)))
                    && speed != null && speed > 0 && speedLimit != null && speedLimit > 0;
            boolean signal = eligible && occupancy >= HIGH_OCCUPANCY_THRESHOLD && 2L * speed <= speedLimit;
            String congestionState = "INSUFFICIENT_DATA";
            if (eligible) {
                eligibleSlots++;
                congestionState = signal ? "SIGNAL" : "NO_SIGNAL";
            }
            if (!adjacent || !signal) {
                episode.flush(episodes);
            }
            if (signal) {
                signalSlots++;
                episode.add(at, occupancy, speed);
            }

            List<String> reasons = new ArrayList<>();
            if (rawRate == null) {
                reasons.add("MISSING_INTENSITY");
            }
            if (occupancy == null) {
                reasons.add("MISSING_OCCUPANCY");
            }
            if (rejected) {
                reasons.add("SOURCE_ERROR");
            } else if ("E".equals(error)) {
                reasons.add("LOW_QUALITY_SOURCE");
            }
            if (delta != null && delta.abs().compareTo(BigDecimal.valueOf(JUMP_MIN_VEH_PER_HOUR)) >= 0
                    && delta.abs().add(delta.abs()).compareTo(baseline) >= 0) {
                reasons.add("SHARP_CHANGE");
            }
            String codes = reasons.isEmpty() ? null : String.join(",", reasons);
            if (shared) {
                samples.add(tuple(stamp, rate, baseline, delta, deltaPct, selectedOccupancy, speed, speedLimit,
                        error, interpolation, level, congestionState, codes, rateSource,
                        baseline == null ? null : previousRateSource, occupancySource, speedSource, occupancy));
            } else {
                samples.add(tuple(stamp, integer(rate), integer(baseline), delta == null ? null : delta.longValueExact(),
                        deltaPct, occupancy, speed, speedLimit, error, interpolation, level, congestionState, codes));
            }
            previous = at;
            previousRate = rate;
            previousRateSource = rateSource;
        }
        episode.flush(episodes);
        return tuple(samples, episodes, usableRateSlots, usableOccupancySlots, eligibleSlots, signalSlots);
    }

    private static Tuple tuple(Object... values) {
        return TupleFactory.getInstance().newTuple(Arrays.asList(values));
    }

    private static BigDecimal decimal(Integer value) {
        return value == null ? null : BigDecimal.valueOf(value);
    }

    private static Integer integer(BigDecimal value) {
        return value == null ? null : value.intValueExact();
    }

    private static final class Episode {
        private LocalDateTime start;
        private LocalDateTime last;
        private int slots;
        private int totalOccupancy;
        private int totalSpeed;

        void add(LocalDateTime at, int occupancy, int speed) {
            if (slots == 0) {
                start = at;
            }
            last = at;
            slots++;
            totalOccupancy += occupancy;
            totalSpeed += speed;
        }

        void flush(DataBag episodes) {
            if (slots >= 2) {
                episodes.add(tuple(start.format(STAMP), last.plusMinutes(MINUTES_PER_SLOT).format(STAMP),
                        slots, slots * MINUTES_PER_SLOT, (double) totalOccupancy / slots,
                        (double) totalSpeed / slots));
            }
            slots = 0;
            totalOccupancy = 0;
            totalSpeed = 0;
        }
    }
}
