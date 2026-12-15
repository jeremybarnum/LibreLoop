import XCTest
@testable import LibreLoop

/// One test per decision the watch makes about its sensor link behind the clock. To change one of
/// them, change its value or function in `WatchLinkPolicy` and the matching test here.
final class WatchLinkPolicyTests: XCTestCase {
    private let policy = WatchLinkPolicy.standard

    // MARK: Hold this link, or let it cycle?

    func testALinkSoonAfterAReadingForLoopIsLeftToCycle() {
        XCTAssertFalse(policy.holdsLink(sinceLastReadingForLoop: 0))
        XCTAssertFalse(policy.holdsLink(sinceLastReadingForLoop: 149))
    }

    func testALinkFromTwoAndAHalfMinutesAfterAReadingForLoopIsHeld() {
        XCTAssertTrue(policy.holdsLink(sinceLastReadingForLoop: 150))
        XCTAssertTrue(policy.holdsLink(sinceLastReadingForLoop: 600))
    }

    func testALinkBeforeAnyReadingForLoopIsLeftToCycle() {
        // The sign-in's own reading goes to Loop; there is nothing to wait for yet.
        XCTAssertFalse(policy.holdsLink(sinceLastReadingForLoop: nil))
    }

    /// The hold exists so that readings reach Loop about five minutes apart. Sign-ins come two to four
    /// minutes apart; a link let go at `holdFrom` could be followed by one four minutes later.
    func testAHeldLinkCoversTheWaitForTheNextReading() {
        let longestGapBetweenSignIns: TimeInterval = 4 * 60 + 4   // seen on a real sensor, loan 239
        let driverPassesAReadingAfter: TimeInterval = 270
        // Without a hold from `holdFrom`, the next reading could come this late:
        XCTAssertGreaterThan(policy.holdFrom + longestGapBetweenSignIns, 5 * 60)
        // With it, the sensor pushes a reading a minute, so one arrives within a minute of the limit.
        XCTAssertLessThanOrEqual(driverPassesAReadingAfter + 60, policy.holdFrom + policy.holdGivenUpAfter)
    }

    // MARK: Give up a hold?

    func testAHoldIsGivenUpOnlyAfterItsLimit() {
        XCTAssertFalse(policy.givesUpHold(heldFor: 210))
        XCTAssertTrue(policy.givesUpHold(heldFor: 211))
    }

    func testReadsComeOftenEnoughToKeepTheAppRunning() {
        // The watch keeps an app running about ten seconds after a Bluetooth event.
        XCTAssertLessThan(policy.readInterval, 10)
    }

    // MARK: Replace the Bluetooth manager at this hang-up?

    func testTheManagerIsReplacedAtHalfTheWatchsLimit() {
        XCTAssertFalse(policy.replacesManager(packetsPushedBehindClock: 99))
        XCTAssertTrue(policy.replacesManager(packetsPushedBehindClock: 100))
        XCTAssertLessThanOrEqual(policy.packetsPerManager, 200 / 2)
    }

    // MARK: Ask for stored readings on a new link?

    func testANewLinkSoonAfterAReadingAsksForNoBackfill() {
        XCTAssertFalse(policy.asksForBackfill(sincePreviousReading: 120, requestFailedOnThisLink: false))
        XCTAssertFalse(policy.asksForBackfill(sincePreviousReading: 359, requestFailedOnThisLink: false))
    }

    func testANewLinkAfterAGapAsksForBackfill() {
        XCTAssertTrue(policy.asksForBackfill(sincePreviousReading: 360, requestFailedOnThisLink: false))
        XCTAssertTrue(policy.asksForBackfill(sincePreviousReading: 3600, requestFailedOnThisLink: false))
    }

    func testAFirstLinkAsksForBackfill() {
        XCTAssertTrue(policy.asksForBackfill(sincePreviousReading: nil, requestFailedOnThisLink: false))
    }

    func testAFailedRequestIsAskedAgainWhateverTheGap() {
        XCTAssertTrue(policy.asksForBackfill(sincePreviousReading: 10, requestFailedOnThisLink: true))
    }
}

/// A manager built from another controller's export reaches its sensor only by a scan until it has a
/// Bluetooth handle; a watch delivers scan results only while the app is on screen, so it says so.
final class SensorSearchReportTests: XCTestCase {
    private func manager(adopted: Bool, released: Bool, handle: UUID?) -> LibreLoopCGMManager {
        let manager = LibreLoopCGMManager()
        var state = manager.state
        state.adoptedFromAnotherController = adopted
        state.controlReleased = released
        state.peripheralID = handle
        manager.state = state
        return manager
    }

    func testAnAdoptedManagerHoldingTheSensorWithNoHandleIsSearching() {
        let m = manager(adopted: true, released: false, handle: nil)
        XCTAssertTrue(m.isSearchingForSensor)
        XCTAssertNotNil(m.shortStatusNote)
    }

    func testAnAdoptedManagerWithAHandleIsNotSearching() {
        let m = manager(adopted: true, released: false, handle: UUID())
        XCTAssertFalse(m.isSearchingForSensor)
        XCTAssertNil(m.shortStatusNote)
    }

    func testAReleasedManagerIsNotSearching() {
        XCTAssertFalse(manager(adopted: true, released: true, handle: nil).isSearchingForSensor)
    }

    func testThePhonesOwnManagerNeverSearches() {
        XCTAssertFalse(manager(adopted: false, released: false, handle: nil).isSearchingForSensor)
    }
}

/// "Ready" is a fact about the take, not about the link at this moment: the link cycles behind a watch's
/// clock, and a sensor that has signed in since the take stays ready between links.
final class SensorControlReadyTests: XCTestCase {
    func testReadyMeansHeldAndSignedInSinceTheTake() {
        let m = LibreLoopCGMManager()
        XCTAssertTrue(m.isControlReady, "a manager that was never released is ready, as before")

        m.awaitingSignInSinceTake = true
        XCTAssertFalse(m.isControlReady, "taken, not signed in yet")

        m.awaitingSignInSinceTake = false
        XCTAssertTrue(m.isControlReady, "signed in since the take, whether or not a link is up now")

        var state = m.state
        state.controlReleased = true
        m.state = state
        XCTAssertFalse(m.isControlReady, "released")
    }
}

/// On a phone the keeper's two answers are what the driver did before the watch work.
final class WatchLinkKeeperOnAPhoneTests: XCTestCase {
    func testAPhoneAsksForBackfillOnEveryLinkAndNeverReusesAPendingConnect() {
        let keeper = WatchLinkKeeper.shared
        XCTAssertTrue(keeper.asksForBackfill(sincePreviousReading: 30, requestFailedOnThisLink: false))
        XCTAssertTrue(keeper.asksForBackfill(sincePreviousReading: nil, requestFailedOnThisLink: false))
        XCTAssertFalse(keeper.reusesPendingConnect)
    }
}
