package com.match.infrastructure.marketdata;

import com.match.application.engine.Engine;
import com.match.application.orderbook.ArrayMatchingEngine;
import com.match.domain.FixedPoint;
import com.match.infrastructure.generated.BookDeltaDecoder;
import com.match.infrastructure.generated.BookSnapshotDecoder;
import com.match.infrastructure.generated.LastTradeDecoder;
import com.match.infrastructure.generated.MessageHeaderDecoder;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Writes tests/golden/match_frames.inc: the market data frames the matching engine's own publisher sends for a small
 * story, taken where it hands them to a reader's stream. Its MarketPublisher runs over its ArrayMatchingEngine; nothing
 * here encodes a frame. Compiled and run against a match checkout by tests/golden/capture-match-frames.sh.
 */
public final class CaptureMatchFrames {
    private static final long BASE = FixedPoint.fromDouble(100.0);
    private static final long MAX = FixedPoint.fromDouble(200.0);
    private static final long TICK = FixedPoint.fromDouble(1.0);
    private static final ArrayMatchingEngine ENGINE = new ArrayMatchingEngine(BASE, MAX, TICK, 1024);
    private static final RecordingAudience.RecordingReader EARLY = new RecordingAudience.RecordingReader();
    private static final RecordingAudience.RecordingReader LATE = new RecordingAudience.RecordingReader();

    public static void main(final String[] args) {
        final RecordingAudience audience = new RecordingAudience(EARLY);
        final MarketPublisher publisher =
                new MarketPublisher(3, ENGINE, Engine.deferredUntilConfig().versions(), audience);

        PublisherRig.flush(publisher); // no command has touched the market

        order(1, true, 109, 1.0);
        order(2, true, 110, 2.0);
        order(3, true, 110, 0.5);
        order(4, false, 120, 3.0);
        order(5, false, 121, 4.0);
        committed(1_000, 1_700_000_001_000_001L);
        PublisherRig.flush(publisher);

        order(6, true, 111, 1.5);       // a new level
        order(7, false, 120, 1.0);      // more on a level
        ENGINE.cancelOrder(5, false);   // a level gone
        committed(2_000, 1_700_000_002_000_002L);
        PublisherRig.flush(publisher);

        order(8, false, 111, 0.5);      // trades with order 6
        publisher.view().traded(41, BASE + 11 * TICK, 1_700_000_003_000_003L);
        committed(3_000, 1_700_000_003_000_003L);
        PublisherRig.flush(publisher);

        audience.readers(EARLY, LATE);  // a reader that joins now
        PublisherRig.flush(publisher);

        print("MATCH_EARLY", EARLY.frames);
        print("MATCH_LATE", LATE.frames);
    }

    private static void order(final long id, final boolean buy, final int price, final double quantity) {
        ENGINE.processLimitOrder(id, 7 + id % 2, buy, FixedPoint.fromDouble(price), FixedPoint.fromDouble(quantity));
    }

    private static void committed(final long version, final long clusterTimeUs) {
        ENGINE.setBookVersion(version);
        ENGINE.setBookTime(clusterTimeUs);
    }

    /** The frames, and what match's own decoders read of each: template, book version, sending time. */
    private static void print(final String name, final List<byte[]> frames) {
        System.out.println("static const std::vector<MatchFrame> " + name + " = {");
        for (final byte[] f : frames) {
            final UnsafeBuffer b = new UnsafeBuffer(f);
            final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(b, 0);
            long version = 0;
            long sentAtUs = 0;
            if (h.templateId() == BookSnapshotDecoder.TEMPLATE_ID) {
                final BookSnapshotDecoder d = new BookSnapshotDecoder().wrapAndApplyHeader(b, 0, h);
                version = d.bookVersion();
                sentAtUs = d.sentAtUs();
            } else if (h.templateId() == BookDeltaDecoder.TEMPLATE_ID) {
                final BookDeltaDecoder d = new BookDeltaDecoder().wrapAndApplyHeader(b, 0, h);
                version = d.bookVersion();
                sentAtUs = d.sentAtUs();
            } else if (h.templateId() != LastTradeDecoder.TEMPLATE_ID) {
                throw new IllegalStateException("template " + h.templateId());
            }
            final StringBuilder out = new StringBuilder("    { " + h.templateId() + ", " + version + ", " + sentAtUs + ", {");
            for (int i = 0; i < f.length; i++) {
                out.append(i % 20 == 0 ? "\n        " : " ").append(String.format("0x%02x,", f[i] & 0xff));
            }
            System.out.println(out + " } },");
        }
        System.out.println("};");
    }

    private CaptureMatchFrames() {
    }
}
