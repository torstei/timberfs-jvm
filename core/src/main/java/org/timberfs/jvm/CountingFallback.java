package org.timberfs.jvm;

/**
 * The default fallback: count diverted records and warn on {@code System.err}
 * (which, under systemd, is the journal — so the drops are already "stored
 * somewhere else" for free), throttled so a long outage cannot flood. Payloads
 * are discarded — swap in {@link FileFallback} when losing them is unacceptable.
 */
public final class CountingFallback implements FallbackSink {

    @Override
    public void spill(byte[] payload, long droppedTotal) {
        // First drop, then powers-of-ten and every 10k thereafter: enough to
        // notice and to see it continuing, without a line per dropped record.
        if (droppedTotal == 1
                || droppedTotal == 10
                || droppedTotal == 100
                || droppedTotal == 1000
                || droppedTotal % 10_000 == 0) {
            System.err.println("timberfs-jvm: timberfs intake unavailable; dropped "
                    + droppedTotal + " log record(s) so far");
        }
    }
}
