import Foundation

/// The rules for a Libre 3 link held by an Apple Watch app that is behind the clock face.
///
/// On a phone the app keeps running, the link stays up for hours and the sensor pushes a reading a
/// minute. A watch app behind the clock is suspended between Bluetooth events, and three things follow:
///
/// 1. The watch retimes the link of a suspended app, and the sensor ends a retimed link at its next
///    minute. The link therefore cycles: sign in, one reading, hang up about a minute later, back one
///    to three minutes after that. A connection always wakes the app, so nothing has to run in between.
/// 2. The watch counts the packets a sensor pushes to an app behind the clock, and closes all of the
///    app's links at about 200. The count belongs to the app's Bluetooth manager and starts again with
///    a new one.
/// 3. Loop wants a reading about every five minutes; the cycle brings one every two to four.
///
/// Each decision the watch makes about the link is one function here. The mechanisms that carry them
/// out (`WatchLinkKeeper`, the backfill request) ask and do not decide.
struct WatchLinkPolicy: Equatable {

    /// From this long after the last reading given to Loop, a sign-in holds the link (the app keeps
    /// itself running with small reads, the sensor then pushes a reading every minute) until the next
    /// reading reaches Loop. Sign-ins are two to four minutes apart, so a link let go later than this
    /// could bring the next reading well past five minutes.
    var holdFrom: TimeInterval = 150

    /// A hold that has brought no reading for Loop after this long is given up.
    var holdGivenUpAfter: TimeInterval = 210

    /// The time between the reads that keep the app running during a hold. The watch keeps an app
    /// running about ten seconds after a Bluetooth event.
    var readInterval: TimeInterval = 8

    /// The Bluetooth manager is replaced, at a hang-up, once this many packets have been pushed to it
    /// behind the clock: half of the watch's limit.
    var packetsPerManager = 100

    /// A link that starts this long or more after the previous reading asks the sensor for its stored
    /// readings. A link that starts sooner has no gap to fill.
    var backfillGap: TimeInterval = 6 * 60

    static let standard = WatchLinkPolicy()

    /// At the end of a sign-in behind the clock: hold this link, or let it cycle?
    func holdsLink(sinceLastReadingForLoop: TimeInterval?) -> Bool {
        guard let since = sinceLastReadingForLoop else { return false }
        return since >= holdFrom
    }

    /// During a hold: give it up?
    func givesUpHold(heldFor: TimeInterval) -> Bool {
        heldFor > holdGivenUpAfter
    }

    /// At a hang-up: replace the Bluetooth manager before asking for the link again?
    func replacesManager(packetsPushedBehindClock: Int) -> Bool {
        packetsPushedBehindClock >= packetsPerManager
    }

    /// On a new link: ask the sensor for its stored readings? An earlier request that failed on this
    /// link is asked again whatever the gap.
    func asksForBackfill(sincePreviousReading: TimeInterval?, requestFailedOnThisLink: Bool) -> Bool {
        if requestFailedOnThisLink { return true }
        guard let since = sincePreviousReading else { return true }
        return since >= backfillGap
    }
}
