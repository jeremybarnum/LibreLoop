//
//  LibreLoopCGMManager+Sharing.swift
//  LibreLoop
//
//  Another controller (a watch) reading the sensor in this one's place.
//
//  A Libre 3 serves one controller at a time, so this is LoopKit's exclusive hand-over, not the
//  side-by-side sharing a Dexcom G7 allows. The controller that paired the sensor (NFC, full
//  handshake) exports what a reconnect needs: the sensor's Bluetooth address, the PIN its last scan
//  issued and the key the pairing produced. A manager built from that export only ever reconnects
//  with the saved key; it never pairs, so it needs no NFC and no app credential. Each controller
//  gets its own session keys from the sensor at every connection.
//
//  Everything the hand-over adds is in this file, except the checks of `controlReleased` in the
//  reconnect code.
//

import Foundation
import LoopKit

extension LibreLoopCGMManager: ExclusiveDeviceControl {

    private enum Key {
        static let serial = "sensorSerial"
        static let address = "bleAddress"
        static let pin = "blePIN"
        static let authKey = "authKey"
        static let activatedAt = "activatedAt"
        static let wearMinutes = "wearDurationMinutes"
        static let warmupMinutes = "warmupDurationMinutes"
        static let generation = "generation"
        static let firmware = "firmwareVersion"
        static let peripheralID = "peripheralID"
    }

    // MARK: Export and adoption

    /// Only what stays the same for a pairing, so the other controller can tell a new export from a
    /// repeat. The Bluetooth handle is this controller's own and stays out.
    public func exportConfiguration() -> SharedPluginConfiguration {
        var export: [String: Any] = [:]
        export[Key.serial] = state.sensorSerial
        export[Key.address] = state.bleAddress
        export[Key.pin] = state.blePIN
        export[Key.activatedAt] = state.activatedAt
        export[Key.wearMinutes] = state.wearDurationMinutes
        export[Key.warmupMinutes] = state.warmupDurationMinutes
        export[Key.generation] = state.generation.map { Int($0) }
        export[Key.firmware] = state.firmwareVersion
        if let serial = state.sensorSerial, let keys = try? LibreLoopKeychain.load(forSensorSerial: serial) {
            export[Key.authKey] = keys.phase5RawKey
        }
        return SharedPluginConfiguration(managerIdentifier: Self.pluginIdentifier, asOf: Date(), state: export)
    }

    /// Built released: the controller that paired the sensor holds it until the host says take.
    public convenience init?(adopting configuration: SharedPluginConfiguration, localState: [String: Any]?) {
        let export = configuration.state
        guard configuration.managerIdentifier == Self.pluginIdentifier,
              let serial = export[Key.serial] as? String,
              let address = export[Key.address] as? String,
              let pin = export[Key.pin] as? Data,
              let authKey = export[Key.authKey] as? Data, authKey.count == 16 else {
            return nil
        }
        self.init()
        do {
            // The session keys are the sensor's to give at each connection; none yet.
            try LibreLoopKeychain.save(
                LibreLoopKeychain.SessionKeys(kEnc: Data(count: 16), ivEnc: Data(count: 8), phase5RawKey: authKey, receiverID: nil),
                forSensorSerial: serial
            )
        } catch {
            llog("adopting: could not save the sensor's key: \(error)")
            return nil
        }
        var adopted = LibreLoopCGMManagerState()
        adopted.sensorSerial = serial
        adopted.bleAddress = address
        adopted.blePIN = pin
        adopted.activatedAt = export[Key.activatedAt] as? Date
        adopted.wearDurationMinutes = export[Key.wearMinutes] as? Int
        adopted.warmupDurationMinutes = export[Key.warmupMinutes] as? Int
        adopted.generation = (export[Key.generation] as? Int).map { UInt16(clamping: $0) }
        adopted.firmwareVersion = export[Key.firmware] as? String
        adopted.peripheralID = (localState?[Key.peripheralID] as? String).flatMap(UUID.init(uuidString:))
        adopted.adoptedFromAnotherController = true
        adopted.controlReleased = true
        self.state = adopted
        llog("adopting: built from another controller's export for sensor \(serial); released until taken")
    }

    public var localState: [String: Any]? {
        state.peripheralID.map { [Key.peripheralID: $0.uuidString] }
    }

    public static func takeControlNeedsSearch(adopting configuration: SharedPluginConfiguration, localState: [String: Any]?) -> Bool {
        localState?[Key.peripheralID] == nil
    }

    // MARK: Release and take

    public var isControlReleased: Bool { state.controlReleased }

    /// Held, and signed in to the sensor since the last take. Not "linked now": the link cycles behind a
    /// watch's clock, and a sensor that has answered since the take is ready between links too.
    public var isControlReady: Bool { !state.controlReleased && !awaitingSignInSinceTake }

    public var hasDevice: Bool { state.sensorSerial != nil }

    /// Stop bidding for the sensor and drop the link, so it advertises for the other controller.
    /// Keys and pairing stay.
    public func releaseControl() {
        guard !state.controlReleased else { return }
        var updated = state
        updated.controlReleased = true
        setState(updated)
        awaitingSignInSinceTake = false
        llog("control: released; dropping the link and standing connect")
        onMain { [self] in
            cancelReconnect()
            isReconnecting = false
            dropLink()
            updateStatusDetail(nil)
        }
    }

    public func takeControl() {
        if state.controlReleased {
            var updated = state
            updated.controlReleased = false
            setState(updated)
            awaitingSignInSinceTake = true
        }
        llog("control: taken; connecting")
        onMain { [self] in
            _ = scanner
            lastReconnectAttemptStartedAt = nil
            scheduleReconnect()
        }
    }

    /// The monitor, the link under it and any connect left standing with the system.
    func dropLink() {
        monitor?.stop()
        monitor = nil
        connectedAt = nil
        scanner.stopScan()
        if let id = state.peripheralID,
           let peripheral = scanner.retrievePeripherals(withIdentifiers: [id]).first {
            scanner.cancelConnection(peripheral)
        }
    }

    /// An export carries no Bluetooth handle, so a manager built from one finds its sensor once by
    /// the name it advertises (its address) and keeps the handle. Any other manager has its own.
    func peripheralIDForReconnect() async throws -> UUID? {
        if let id = state.peripheralID { return id }
        guard state.adoptedFromAnotherController, let address = state.bleAddress else { return nil }
        llog("reconnect: no Bluetooth handle yet; searching for \(address)")
        try await LibreLoopPairingService.awaitReady(scanner: scanner)
        let found = try await LibreLoopPairingService.scanForSensorNG(scanner: scanner, bleAddress: address, timeout: 120)
        await MainActor.run {
            var updated = self.state
            updated.peripheralID = found.id
            self.setState(updated)
        }
        return found.id
    }

    /// A manager built from an export, holding the sensor, with no Bluetooth handle yet: it can reach
    /// the sensor only by a scan, which a watch delivers to an app only while it is on screen. The
    /// host tells the person to keep the app open (LoopKit's `isSearchingForSensor`).
    public var isSearchingForSensor: Bool {
        state.adoptedFromAnotherController && !state.controlReleased && state.peripheralID == nil
    }

    public var shortStatusNote: String? {
        isSearchingForSensor
            ? LocalizedString("Looking for your sensor. Keep the app open until it connects.",
                              comment: "Watch note while it searches for a Libre 3 sensor it has not connected to")
            : nil
    }

    // MARK: State report

    public func exportStateReport() -> DeviceStateReport {
        var report: [String: Any] = [:]
        report[Key.serial] = state.sensorSerial
        report["latestReadingTimestamp"] = state.latestReadingTimestamp
        return DeviceStateReport(managerIdentifier: Self.pluginIdentifier, asOf: Date(), state: report)
    }

    /// Nothing to take on: on taking the sensor back this manager reconnects and asks the sensor
    /// itself for the readings since its own last one.
    public func syncDeviceState(from report: DeviceStateReport) async {}

    private func onMain(_ work: @escaping () -> Void) {
        if Thread.isMainThread { work() } else { DispatchQueue.main.async(execute: work) }
    }
}

/// The watch loads this kit at run time, as the phone loads its plugins: this is the watch
/// framework's principal class.
@objc(LibreLoopWatchPlugin)
final class LibreLoopWatchPlugin: NSObject, CGMManagerPlugin {
    var cgmManagerType: CGMManager.Type? { LibreLoopCGMManager.self }
}
