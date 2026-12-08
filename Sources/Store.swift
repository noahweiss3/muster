import AppKit
import CoreServices
import OSLog

/// Owns the session list. Rescans on file-system events from the apps' own
/// folders (coalesced) plus a slow timer for time-based transitions, on a
/// background queue; delivers sorted snapshots on the main thread. Readers are
/// told which directories changed, so a scan re-reads only those.
final class Store {
    static let shared = Store()

    static let staleWorking: TimeInterval = 20 * 60   // "working" this quiet is shown as idle
    static let tick: TimeInterval = 5                 // for permission waits and staleness
    static let minInterval: TimeInterval = 1          // agents write constantly; one rescan a second is plenty
    static let fullPass: TimeInterval = 30            // re-read everything now and then, in case an event went missing

    private(set) var sessions: [Session] = []
    private(set) var sources: [Agent: SourceState] = [:]
    private var observers: [([Session]) -> Void] = []

    private let queue = DispatchQueue(label: "muster.scan", qos: .utility)
    private let claude = ClaudeReader()
    /// Whether Muster's Claude hook is in place, read at most every few seconds.
    private var hookChecked: (at: Date, on: Bool) = (.distantPast, false)
    private var claudeHooked: Bool {
        if Date().timeIntervalSince(hookChecked.at) > 5 { hookChecked = (Date(), !Self.demo && HookInstaller.isInstalled(.claude)) }
        return hookChecked.on
    }
    private let codex = CodexReader()
    private let cursor = CursorReader()
    private var stream: FSEventStreamRef?
    private var watched: [String] = []
    private var timer: Timer?
    private var pending = false
    private var changes = Changes.all                 // since the last scan; the first one reads everything
    private var lastFull = Date()
    private var scanned: Set<Agent> = []              // readers on during the last scan
    private var lastScan = Date.distantPast
    private var lastFound: [Session] = []
    private var opened: [String: Double]
    private var firstRun: Bool

    private init() {
        let saved = UserDefaults.standard.dictionary(forKey: "opened") as? [String: Double]
        opened = saved ?? [:]
        firstRun = saved == nil
    }

    func observe(_ f: @escaping ([Session]) -> Void) {
        observers.append(f)
        f(sessions)
    }

    /// `--demo`: sample sessions instead of your own, for screenshots and recordings.
    static let demo = CommandLine.arguments.contains("--demo")

    func start() {
        RemoteSessions.shared.onChange = { [weak self] in self?.refreshPrompts() }
        RemoteSessions.shared.start()
        if Self.demo {
            sources = [.claude: .ok(3), .codex: .ok(2), .cursor: .ok(2)]
            if CommandLine.arguments.contains("--question") { Prompts.shared.addDemoQuestion() }
            else if !Demo.autoplay { Prompts.shared.addDemoPrompt() }
            publish(Session.samples)
            return
        }
        watch()
        timer = Timer.scheduledTimer(withTimeInterval: Self.tick, repeats: true) { [weak self] _ in self?.rescan() }
        rescan()
    }

    func rescan() {
        guard !pending, !Self.demo else { return }
        pending = true
        let wait = Self.minInterval - Date().timeIntervalSince(lastScan)
        guard wait <= 0 else {
            DispatchQueue.main.asyncAfter(deadline: .now() + wait) { [weak self] in
                self?.pending = false
                self?.rescan()
            }
            return
        }
        lastScan = Date()
        if lastScan.timeIntervalSince(lastFull) >= Self.fullPass { changes.full = true }
        if changes.full {
            lastFull = lastScan
            watch()   // a folder that appeared since launch gets watched too
        }
        let enabled = Settings.enabledAgents
        let fresh = enabled.subtracting(scanned)          // just turned on: it missed its events
        scanned = enabled
        let changed = changes
        changes = Changes()
        let hooked = claudeHooked
        queue.async { [weak self] in
            guard let self else { return }
            self.claude.promptsByHook = hooked
            let found: [Session] = autoreleasepool {
                let now = Date()
                let since = { (a: Agent) in fresh.contains(a) ? Changes.all : changed }
                var all: [Session] = []
                if enabled.contains(.claude) { all += self.claude.scan(now: now, changes: since(.claude)) }
                if enabled.contains(.codex) { all += self.codex.scan(now: now, changes: since(.codex)) }
                if enabled.contains(.cursor) { all += self.cursor.scan(now: now, changes: since(.cursor)) }
                return all.compactMap { s in
                    var s = s
                    if s.status == .working, now.timeIntervalSince(max(s.since, s.lastActivity ?? s.since)) > Self.staleWorking {
                        s.status = .idle
                    }
                    if s.status.section == .recent, now.timeIntervalSince(s.since) > recentWindow { return nil }
                    return s
                }
            }
            if changed.full { malloc_zone_pressure_relief(nil, 0) }
            let sources: [Agent: SourceState] = [.claude: self.claude.state, .codex: self.codex.state, .cursor: self.cursor.state]
            DispatchQueue.main.async {
                self.pending = false
                self.sources = sources
                self.publish(found)
                if !self.changes.isEmpty { self.rescan() }   // events that arrived mid-scan
            }
        }
    }

    /// A prompt arrived or was answered: re-sort without rescanning.
    func refreshPrompts() { publish(lastFound) }

    /// Opening a session marks it read.
    func markOpened(_ s: Session) {
        guard !Self.demo else { return }
        opened[s.id] = Date().timeIntervalSince1970
        UserDefaults.standard.set(opened, forKey: "opened")
        publish(lastFound)
    }

    private func publish(_ found: [Session]) {
        lastFound = found
        if !Self.demo { Prompts.shared.resolve(with: found) }
        if firstRun {
            // Everything already finished before Muster was installed counts as read.
            firstRun = false
            let now = Date().timeIntervalSince1970
            for s in found where s.status == .done { opened[s.id] = now }
            UserDefaults.standard.set(opened, forKey: "opened")
        }
        let cutoff = Date().timeIntervalSince1970 - 86400
        opened = opened.filter { $0.value > cutoff }
        var next = (found + RemoteSessions.shared.sessions).map { s -> Session in
            var s = s
            s.unread = s.status == .done && (opened[s.id] ?? 0) < s.since.timeIntervalSince1970
            if let p = Prompts.shared.prompt(for: s) {
                s.promptID = p.id
                s.status = .needsYou
                s.fault = nil
            }
            return s
        } + orphanPrompts(found + RemoteSessions.shared.sessions)
        next.sort { a, b in a.status != b.status ? a.status < b.status : a.since > b.since }
        guard next != sessions else { return }
        sessions = next
        observers.forEach { $0(next) }
    }

    /// A prompt from a session no scan has seen yet still gets a row.
    private func orphanPrompts(_ found: [Session]) -> [Session] {
        var result: [String: Session] = [:]
        for p in Prompts.shared.pending.values {
            guard !found.contains(where: {
                $0.agent == p.agent && $0.sid == p.sessionID && $0.remoteHost == p.remoteHost
            }) else { continue }
            var s = Session(agent: p.agent, sid: p.sessionID, status: .needsYou, since: p.created,
                            title: "", project: p.project, appID: "")
            s.promptID = p.id
            s.remoteHost = p.remoteHost
            if let previous = result[s.id], previous.since > s.since { continue }
            result[s.id] = s
        }
        return Array(result.values)
    }

    /// Watches the readers' folders that exist. Each event names a directory whose
    /// entries or files changed; the next scan re-reads just those.
    private func watch() {
        let existing = (claude.watchPaths + codex.watchPaths + cursor.watchPaths).filter { FileManager.default.fileExists(atPath: $0) }
        guard existing != watched else { return }
        if let stream {
            FSEventStreamStop(stream)
            FSEventStreamInvalidate(stream)
            FSEventStreamRelease(stream)
            self.stream = nil
        }
        watched = existing
        guard !existing.isEmpty else { return }
        var ctx = FSEventStreamContext(version: 0, info: Unmanaged.passUnretained(self).toOpaque(),
                                       retain: nil, release: nil, copyDescription: nil)
        let callback: FSEventStreamCallback = { _, info, count, paths, flags, _ in
            guard let info else { return }
            let store = Unmanaged<Store>.fromOpaque(info).takeUnretainedValue()
            let names = paths.assumingMemoryBound(to: UnsafePointer<CChar>.self)
            let lost = FSEventStreamEventFlags(kFSEventStreamEventFlagUserDropped | kFSEventStreamEventFlagKernelDropped
                                               | kFSEventStreamEventFlagRootChanged)
            let subtree = FSEventStreamEventFlags(kFSEventStreamEventFlagMustScanSubDirs)
            for i in 0..<count {
                if flags[i] & lost != 0 { store.changes.full = true; continue }
                store.changes.add(String(cString: names[i]), subtree: flags[i] & subtree != 0)
            }
            store.rescan()
        }
        stream = FSEventStreamCreate(nil, callback, &ctx, existing as CFArray,
                                     FSEventStreamEventId(kFSEventStreamEventIdSinceNow), 0.4,
                                     FSEventStreamCreateFlags(kFSEventStreamCreateFlagNoDefer))
        if let stream {
            FSEventStreamSetDispatchQueue(stream, .main)
            FSEventStreamStart(stream)
        }
    }
}

enum Opener {
    private static let iTermID = "com.googlecode.iterm2"
    private static let terminalQueue = DispatchQueue(label: "muster.open-terminal", qos: .userInitiated)
    private static let terminalLog = Logger(subsystem: "dev.muster", category: "iTermRouting")
    private static var navigation: UInt64 = 0  // main queue

    /// Opens a held approval in its terminal pane or the agent's own app.
    static func open(_ s: Session) {
        guard !Store.demo else { return }
        navigation &+= 1
        let request = navigation
        Store.shared.markOpened(s)
        Stats.record(.jumped)
        if E2E.on { E2E.opening = s }
        if let host = s.remoteHost {
            if let id = s.promptID { Prompts.shared.release(id); Store.shared.refreshPrompts() }
            // Codex's host-aware thread links use the SSH alias registered by its host discovery.
            if s.agent == .codex {
                let hostID = SSHHost(name: host).codexHostID
                if openURL("codex://threads/\(encode(s.sid))?hostId=\(encode(hostID))") { return }
            }
            let alert = NSAlert()
            alert.messageText = "Session on \(host)"
            alert.informativeText = "Continue this session on its host. Any approval waiting in Muster returns to the agent."
            alert.addButton(withTitle: "Copy SSH command")
            alert.addButton(withTitle: "Cancel")
            NSApp.activate(ignoringOtherApps: true)
            if alert.runModal() == .alertFirstButtonReturn {
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString("ssh -t -- " + host, forType: .string)
            }
            return
        }
        let prompt = s.promptID.flatMap { Prompts.shared.pending[$0] }
        if let prompt, let tty = prompt.origin?.tty {
            openTerminal(tty, for: prompt, request: request)
            return
        }
        if s.codexClient == .tui, s.status == .needsYou {
            openCodexTerminal(s, for: prompt, request: request)
            return
        }
        // The directory heuristic is only for sessions without a hook or a desktop mapping.
        let mayUseDirectory = s.promptID == nil && s.appID.isEmpty && s.codexClient != .desktop
        let host = prompt?.origin?.app ?? (mayUseDirectory ? ProcessHost.app(running: s) : nil)
        if let host, !E2E.on, !s.agent.bundleIDs.contains(host.bundleIdentifier ?? "") {
            host.activate()
            return
        }
        switch s.agent {
        case .claude:
            if !s.appID.isEmpty {
                let path = s.status == .needsYou ? "needs-input" : "continue"
                if openURL("claude://code/\(path)?session=\(encode(s.appID))&source=muster") { return }
            }
        case .codex:
            if openURL("codex://threads/\(encode(s.sid))") { return }
        case .cursor:
            if openURL("cursor://anysphere.cursor-deeplink/agent?id=\(encode(s.sid))") { return }
        }
        activate(s.agent)
    }

    private static func openTerminal(_ tty: String, for prompt: Prompt, request: UInt64) {
        if E2E.on {
            if let panes = fixturePanes("cli-panes"), let pane = uniquePane(in: panes, tty: tty) {
                openCLIFixturePane(pane, for: prompt)
                return
            }
            let pane = fixturePanes()?.first { $0.tty == tty } ?? ITermPane(tty: tty, sessionID: nil, title: "", footer: "")
            openFixturePane(pane, for: prompt)
            return
        }
        if let host = prompt.origin?.app, host.bundleIdentifier != iTermID {
            if host.activate() { Prompts.shared.releaseAfterOpening(prompt.id) }
            return
        }
        guard let terminal = NSRunningApplication.runningApplications(withBundleIdentifier: iTermID).first else { return }
        terminalQueue.async {
            if let cli = iTermCLI(in: terminal), let panes = cliPanes(cli, matching: [tty], readFooter: false),
               let pane = uniquePane(in: panes, tty: tty),
               focusCLI(pane, using: cli, in: terminal, for: prompt, request: request) { return }
            guard isCurrentNavigation(request) else { return }
            focusITerm(tty, agent: prompt.agent, in: terminal, for: prompt,
                      activateIfUnresolved: prompt.origin?.app?.bundleIdentifier == iTermID)
        }
    }

    private struct ITermPane: Decodable {
        let tty: String
        let sessionID: String?
        let title: String
        let footer: String

        var threadIDs: Set<UUID> {
            Set(footer.split(whereSeparator: { $0 == "·" || $0.isNewline }).compactMap {
                UUID(uuidString: $0.trimmingCharacters(in: .whitespaces))
            })
        }

        func showsTitle(_ expected: String) -> Bool {
            title.components(separatedBy: " | ").contains { component in
                var label = component.trimmingCharacters(in: .whitespaces)
                // The default activity spinner precedes the first title segment.
                while let first = label.unicodeScalars.first, first == "●" || (0x2800...0x28ff).contains(first.value) {
                    label = String(label.unicodeScalars.dropFirst()).trimmingCharacters(in: .whitespaces)
                }
                return label == expected
            }
        }
    }

    private final class ITermFocusFixture: Decodable {
        let activeSessionID: String
        let appIsFrontmost: Bool?
        let afterForegroundRequest: ITermFocusFixture?
    }

    private struct ITermCLIEntry: Decodable {
        let id: String
        let tty: String?
        let formatted: String?
    }

    private static func fixtureData(_ name: String) -> Data? {
        let path = URL(fileURLWithPath: home).appendingPathComponent("muster-e2e-terminal-\(name).json")
        return try? Data(contentsOf: path)
    }

    private static func fixturePanes(_ name: String = "panes") -> [ITermPane]? {
        fixtureData(name).flatMap { try? JSONDecoder().decode([ITermPane].self, from: $0) }
    }

    private static func uniquePane(in panes: [ITermPane], tty: String) -> ITermPane? {
        let matches = panes.filter { $0.tty == tty }
        return matches.count == 1 ? matches[0] : nil
    }

    private static func openCLIFixturePane(_ pane: ITermPane, for prompt: Prompt?) {
        guard let id = pane.sessionID, let guid = UUID(uuidString: id)
        else { return E2E.record("activate:iterm") }
        let opening = E2E.opening
        E2E.record("iterm-cli:focus:" + id)
        guard let current = fixtureData("cli-focus").flatMap({ try? JSONDecoder().decode(ITermFocusFixture.self, from: $0) })
        else { return }
        if current.appIsFrontmost == false {
            E2E.opening = opening
            E2E.record("iterm-cli:foreground")
            guard let confirmed = current.afterForegroundRequest,
                  matchesCLIFocus(confirmed.activeSessionID, guid: guid, foreground: confirmed.appIsFrontmost == true)
            else { return }
        } else {
            guard matchesCLIFocus(current.activeSessionID, guid: guid, foreground: true) else { return }
        }
        if let prompt { Prompts.shared.releaseAfterOpening(prompt.id) }
    }

    private static func openFixturePane(_ pane: ITermPane, for prompt: Prompt?) {
        if let fixture = fixtureData("focus") {
            let identities = fixtureData("identities").flatMap { try? JSONDecoder().decode([String: String].self, from: $0) }
            guard let target = revealTarget(pane.sessionID ?? identities?[pane.tty]) else { return E2E.record("activate:iterm") }
            E2E.record(target.url.absoluteString)
            let current = try? JSONDecoder().decode(ITermFocusFixture.self, from: fixture)
            guard let current, sessionGUID(current.activeSessionID) == target.guid else { return }
        } else {
            E2E.record("iterm:" + pane.tty)
        }
        if let prompt { Prompts.shared.releaseAfterOpening(prompt.id) }
    }

    private static func openCodexTerminal(_ session: Session, for prompt: Prompt?, request: UInt64) {
        let title: String? = codexPaneTitle(session.codexThreadName).flatMap { label in
            Store.shared.sessions.contains { other in
                other.sid != session.sid && other.remoteHost == nil && other.codexClient == .tui
                    && codexPaneTitle(other.codexThreadName) == label
            } ? nil : label
        }
        if E2E.on {
            if let panes = fixturePanes("cli-panes") {
                guard let pane = codexPane(in: panes, sid: session.sid, title: title)
                else { return E2E.record("activate:iterm") }
                openCLIFixturePane(pane, for: prompt)
                return
            }
            guard let pane = codexPane(in: fixturePanes() ?? [], sid: session.sid, title: title)
            else { return E2E.record("activate:iterm") }
            openFixturePane(pane, for: prompt)
            return
        }
        guard let terminal = NSRunningApplication.runningApplications(withBundleIdentifier: iTermID).first else { return }
        terminalQueue.async {
            let ttys = ProcessHost.foregroundCodexTTYs()
            let pane: ITermPane?
            if let cli = iTermCLI(in: terminal), let panes = cliPanes(cli, matching: ttys, readFooter: true) {
                pane = codexPane(in: panes, sid: session.sid, title: title)
                if let pane, focusCLI(pane, using: cli, in: terminal, for: prompt, request: request) { return }
            } else {
                guard isCurrentNavigation(request) else { return }
                pane = codexPane(in: iTermCodexPanes(ttys: ttys), sid: session.sid, title: title)
            }
            guard isCurrentNavigation(request) else { return }
            guard let pane else {
                terminalLog.notice("No exact iTerm pane matched the Codex thread")
                DispatchQueue.main.async {
                    if navigation == request { terminal.activate() }
                }
                return
            }
            focusITerm(pane.tty, agent: .codex, in: terminal, for: prompt, activateIfUnresolved: true)
        }
    }

    private static func codexPaneTitle(_ name: String?) -> String? {
        guard let name = name?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty else { return nil }
        return name.count > 48 ? String(name.prefix(45)) + "..." : name
    }

    private static func codexPane(in panes: [ITermPane], sid: String, title: String?) -> ITermPane? {
        let observed = panes.map { (pane: $0, ids: $0.threadIDs) }
        if let id = UUID(uuidString: sid) {
            let matching = observed.filter { $0.ids.contains(id) }
            if !matching.isEmpty {
                return matching.count == 1 && matching[0].ids.count == 1 ? matching[0].pane : nil
            }
        }
        guard let title else { return nil }
        let matching = observed.filter { $0.ids.isEmpty && $0.pane.showsTitle(title) }
        return matching.count == 1 ? matching[0].pane : nil
    }

    private static func iTermCLI(in terminal: NSRunningApplication) -> URL? {
        guard let url = terminal.bundleURL?.appendingPathComponent("Contents/Resources/utilities/it2"),
              FileManager.default.isExecutableFile(atPath: url.path) else { return nil }
        return url
    }

    private static func cliPanes(_ cli: URL, matching ttys: Set<String>, readFooter: Bool) -> [ITermPane]? {
        guard !ttys.isEmpty else { return [] }
        let args = readFooter ? ["session", "list", "--json", "--format", #"\(session.terminalWindowName)"#]
                              : ["session", "list", "--json"]
        guard let data = iTermCLIOutput(cli, args), let entries = try? JSONDecoder().decode([ITermCLIEntry].self, from: data)
        else {
            terminalLog.notice("iTerm CLI pane enumeration failed")
            return nil
        }
        var panes: [ITermPane] = []
        for entry in entries {
            guard let tty = entry.tty, ttys.contains(tty), UUID(uuidString: entry.id) != nil else { continue }
            let footer: String
            if readFooter {
                guard let output = iTermCLIOutput(cli, ["session", "read", "--lines", "16", "--session", entry.id])
                else {
                    terminalLog.notice("iTerm CLI could not read a candidate pane")
                    return nil
                }
                footer = String(decoding: output, as: UTF8.self)
            } else {
                footer = ""
            }
            panes.append(ITermPane(tty: tty, sessionID: entry.id, title: entry.formatted ?? "", footer: footer))
        }
        terminalLog.notice("iTerm CLI returned \(panes.count, privacy: .public) panes for \(ttys.count, privacy: .public) foreground devices")
        return panes
    }

    /// Returns true once the CLI has dispatched the selection. An unverified
    /// selection keeps its approval held.
    private static func focusCLI(_ pane: ITermPane, using cli: URL, in terminal: NSRunningApplication,
                                 for prompt: Prompt?, request: UInt64) -> Bool {
        guard isCurrentNavigation(request) else { return true }
        guard !terminal.isTerminated, let id = pane.sessionID, let guid = UUID(uuidString: id),
              iTermCLIOutput(cli, ["app", "activate"]) != nil else {
            terminalLog.notice("iTerm CLI could not prepare an exact pane selection")
            return false
        }
        guard isCurrentNavigation(request) else { return true }
        guard iTermCLIOutput(cli, ["session", "focus", id]) != nil else {
            terminalLog.notice("iTerm CLI could not dispatch an exact pane selection")
            return false
        }
        if iTermIsFrontmost(terminal, request: request) {
            if verifyCLIFocus(guid, using: cli, in: terminal, for: prompt, request: request) { return true }
            if iTermIsFrontmost(terminal, request: request) {
                terminalLog.notice("iTerm CLI could not verify the exact active pane")
                return true
            }
        }
        requestCLIForeground(id, guid: guid, using: cli, in: terminal, for: prompt, request: request)
        return true
    }

    private static func isCurrentNavigation(_ request: UInt64) -> Bool {
        DispatchQueue.main.sync { navigation == request }
    }

    private static func iTermIsFrontmost(_ terminal: NSRunningApplication, request: UInt64) -> Bool {
        DispatchQueue.main.sync {
            navigation == request && NSWorkspace.shared.frontmostApplication?.processIdentifier == terminal.processIdentifier
        }
    }

    private static func matchesCLIFocus(_ activeID: String, guid: UUID, foreground: Bool) -> Bool {
        foreground && sessionGUID(activeID) == guid
    }

    private static func verifyCLIFocus(_ guid: UUID, using cli: URL, in terminal: NSRunningApplication,
                                       for prompt: Prompt?, request: UInt64) -> Bool {
        for attempt in 0..<3 {
            if iTermIsFrontmost(terminal, request: request),
               let data = iTermCLIOutput(cli, ["session", "get-var", "session.id", "--session", "active"]),
               let active = try? JSONDecoder().decode(String.self, from: data) {
                let confirmed = DispatchQueue.main.sync {
                    guard navigation == request else { return false }
                    let foreground = NSWorkspace.shared.frontmostApplication?.processIdentifier == terminal.processIdentifier
                    guard matchesCLIFocus(active, guid: guid, foreground: foreground) else { return false }
                    terminalLog.notice("iTerm CLI verified the exact active pane")
                    if let prompt { Prompts.shared.releaseAfterOpening(prompt.id) }
                    return true
                }
                if confirmed { return true }
            }
            if attempt < 2 { Thread.sleep(forTimeInterval: 0.12) }
        }
        return false
    }

    private static func requestCLIForeground(_ id: String, guid: UUID, using cli: URL, in terminal: NSRunningApplication,
                                             for prompt: Prompt?, request: UInt64) {
        DispatchQueue.main.async {
            guard navigation == request, !terminal.isTerminated, let url = terminal.bundleURL else { return }
            let config = NSWorkspace.OpenConfiguration()
            config.activates = true
            config.createsNewApplicationInstance = false
            config.allowsRunningApplicationSubstitution = false
            config.addsToRecentItems = false
            terminalLog.notice("Requesting the iTerm foreground after exact pane selection")
            NSWorkspace.shared.openApplication(at: url, configuration: config) { app, error in
                guard error == nil, app?.processIdentifier == terminal.processIdentifier else {
                    terminalLog.notice("Workspace could not activate the same iTerm process")
                    return
                }
                terminalQueue.async {
                    if verifyCLIFocus(guid, using: cli, in: terminal, for: prompt, request: request) { return }
                    guard iTermIsFrontmost(terminal, request: request) else {
                        terminalLog.notice("iTerm foreground recovery did not confirm the active application")
                        return
                    }
                    // Activation can restore a different window. Give the exact pane one more selection.
                    if iTermCLIOutput(cli, ["session", "focus", id]) != nil,
                       verifyCLIFocus(guid, using: cli, in: terminal, for: prompt, request: request) { return }
                    terminalLog.notice("iTerm foreground recovery could not verify the exact active pane")
                }
            }
        }
    }

    private static func iTermCodexPanes(ttys: Set<String>) -> [ITermPane] {
        guard !ttys.isEmpty else {
            terminalLog.notice("Found no foreground Codex terminal devices")
            return []
        }
        guard let output = commandOutput("/usr/bin/osascript", ["-e", iTermPaneDetails] + ttys.sorted()) else {
            terminalLog.notice("iTerm pane enumeration failed for \(ttys.count, privacy: .public) foreground devices")
            return []
        }
        let panes = output.components(separatedBy: "\u{1e}").compactMap { record -> ITermPane? in
            let fields = record.components(separatedBy: "\u{1f}")
            guard fields.count == 3, ttys.contains(fields[0]) else { return nil }
            return ITermPane(tty: fields[0], sessionID: nil, title: fields[1], footer: fields[2])
        }
        terminalLog.notice("iTerm returned \(panes.count, privacy: .public) panes for \(ttys.count, privacy: .public) foreground devices")
        return panes
    }

    private static func normalizedSessionID(_ termID: String) -> String? {
        let parts = termID.split(maxSplits: 1, whereSeparator: { $0 == "." || $0 == ":" })
        guard parts.count == 2, parts[0].range(of: #"^w[0-9]+t[0-9]+p[0-9]+$"#, options: .regularExpression) != nil,
              UUID(uuidString: String(parts[1])) != nil else { return nil }
        return "\(parts[0]):\(parts[1])"
    }

    private static func sessionGUID(_ sessionID: String) -> UUID? {
        if let guid = UUID(uuidString: sessionID) { return guid }
        return normalizedSessionID(sessionID)?.split(separator: ":").last.flatMap { UUID(uuidString: String($0)) }
    }

    private static func revealTarget(_ sessionID: String?) -> (url: URL, guid: UUID)? {
        guard let sessionID = sessionID.flatMap({ normalizedSessionID($0) }),
              let guid = sessionGUID(sessionID),
              let url = URL(string: "iterm2:reveal?sessionid=\(sessionID)") else { return nil }
        return (url, guid)
    }

    private static func focusITerm(_ tty: String, agent: Agent, in terminal: NSRunningApplication, for prompt: Prompt?,
                                   activateIfUnresolved: Bool) {
        guard !terminal.isTerminated, let appURL = terminal.bundleURL else { return }
        let identity = ProcessHost.iTermIdentity(tty: tty, agent: agent)
        let nativeID: String?
        switch identity {
        case .exact(let id):
            nativeID = id
        case .unavailable:
            nativeID = nil
            terminalLog.notice("No native iTerm process identity for the matched pane")
        case .ambiguous:
            terminalLog.notice("Conflicting native iTerm identities for the matched pane")
            return
        }
        let urlTypes = Bundle(url: appURL)?.object(forInfoDictionaryKey: "CFBundleURLTypes") as? [[String: Any]] ?? []
        let hasScheme = urlTypes.contains { ($0["CFBundleURLSchemes"] as? [String])?.contains("iterm2") == true }
        guard hasScheme, let target = revealTarget(nativeID) else {
            terminalLog.notice("Native iTerm reveal unavailable for the matched pane")
            let result = commandOutput("/usr/bin/osascript", ["-e", iTermFocus, tty])
            DispatchQueue.main.async {
                if result?.trimmingCharacters(in: .whitespacesAndNewlines) == "true" {
                    if let prompt { Prompts.shared.releaseAfterOpening(prompt.id) }
                } else if activateIfUnresolved {
                    terminal.activate()
                }
            }
            return
        }
        terminalLog.notice("Accepted one native iTerm process identity for the matched pane")
        NSWorkspace.shared.open([target.url], withApplicationAt: appURL, configuration: NSWorkspace.OpenConfiguration()) { app, error in
            guard error == nil, app?.processIdentifier == terminal.processIdentifier else {
                terminalLog.notice("Could not dispatch the session reveal to the running iTerm app")
                return
            }
            terminalQueue.async {
                let activeTTY = commandOutput("/usr/bin/osascript", ["-e", iTermActivePane, tty])?
                    .trimmingCharacters(in: .whitespacesAndNewlines)
                guard activeTTY == tty else {
                    terminalLog.notice("iTerm session reveal could not verify the exact active pane")
                    return
                }
                terminalLog.notice("iTerm session reveal verified the exact active pane")
                if let prompt {
                    DispatchQueue.main.async { Prompts.shared.releaseAfterOpening(prompt.id) }
                }
            }
        }
    }

    // Inspect the visible footer only when opening a Codex thread in iTerm.
    private static let iTermPaneDetails = """
        on run argv
            set fieldSeparator to character id 31
            set paneRecords to {}
            tell application id "com.googlecode.iterm2"
                repeat with w in windows
                    repeat with t in tabs of w
                        repeat with p in sessions of t
                            set paneTTY to tty of p
                            if argv contains paneTTY then
                                set paneTitle to ""
                                try
                                    tell p to set paneTitle to variable named "session.terminalWindowName"
                                    if paneTitle is missing value then set paneTitle to ""
                                end try
                                set visibleLines to paragraphs of (text of p)
                                set lineCount to count visibleLines
                                if lineCount > 4 then set visibleLines to items (lineCount - 3) thru lineCount of visibleLines
                                set AppleScript's text item delimiters to linefeed
                                set paneFooter to visibleLines as text
                                set end of paneRecords to paneTTY & fieldSeparator & paneTitle & fieldSeparator & paneFooter
                            end if
                        end repeat
                    end repeat
                end repeat
            end tell
            set AppleScript's text item delimiters to character id 30
            return paneRecords as text
        end run
        """

    private static let iTermActivePane = """
        on run argv
            set targetTTY to item 1 of argv
            tell application id "com.googlecode.iterm2"
                repeat 8 times
                    if frontmost then
                        try
                            set activeTTY to tty of current session of current window
                            if activeTTY is targetTTY then return activeTTY
                        end try
                    end if
                    delay 0.1
                end repeat
            end tell
            return ""
        end run
        """

    private static let iTermFocus = """
        on run argv
            set targetTTY to item 1 of argv
            tell application id "com.googlecode.iterm2"
                repeat with w in windows
                    repeat with t in tabs of w
                        repeat with p in sessions of t
                            if tty of p is targetTTY then
                                if miniaturized of w then set miniaturized of w to false
                                select t
                                select p
                                set frontmost of w to true
                                activate
                                return (tty of current session of current window is targetTTY)
                            end if
                        end repeat
                    end repeat
                end repeat
            end tell
            return false
        end run
        """

    static func activate(_ agent: Agent) {
        if E2E.on { return E2E.record("activate:" + agent.rawValue) }
        guard let url = agent.bundleIDs.lazy.compactMap({ NSWorkspace.shared.urlForApplication(withBundleIdentifier: $0) }).first
        else { return }
        NSWorkspace.shared.openApplication(at: url, configuration: NSWorkspace.OpenConfiguration())
    }

    private static func openURL(_ s: String) -> Bool {
        if E2E.on { E2E.record(s); return true }
        guard let url = URL(string: s), NSWorkspace.shared.urlForApplication(toOpen: url) != nil else { return false }
        return NSWorkspace.shared.open(url)
    }

    private static func encode(_ s: String) -> String {
        s.addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed.subtracting(CharacterSet(charactersIn: "&=?/"))) ?? s
    }
}

enum ProcessHost {
    struct Origin {
        let tty: String?
        let app: NSRunningApplication?
    }

    enum ITermIdentity {
        case exact(String), unavailable, ambiguous
    }

    private struct OriginLookup {
        let client: UInt16
        let server: UInt16
        let complete: (Origin?) -> Void
    }

    private static let originQueue = DispatchQueue(label: "muster.hook-origin", qos: .userInitiated)
    private static var queuedOrigins: [OriginLookup] = []
    private static var lookingUpOrigins = false

    /// Identifies the peer while it still owns the connection for the held request.
    static func findOrigin(of exchange: HookServer.Exchange, completion: @escaping (Origin?) -> Void) {
        guard let client = exchange.clientPort else { completion(nil); return }
        queuedOrigins.append(OriginLookup(client: client, server: exchange.serverPort, complete: completion))
        guard !lookingUpOrigins else { return }
        lookingUpOrigins = true
        // Concurrent hooks share one socket snapshot.
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.015, execute: resolveOrigins)
    }

    private static func resolveOrigins() {
        let batch = queuedOrigins
        queuedOrigins.removeAll(keepingCapacity: true)
        originQueue.async {
            let servers = Set(batch.map(\.server))
            let clients = Dictionary(uniqueKeysWithValues: servers.map { ($0, clientPIDs(on: $0)) })
            let matches = batch.map { ($0, clients[$0.server]?[$0.client]) }
            let pids = Set(matches.compactMap { $0.1 })
            // Legacy e2e fixtures inherit the terminal running the harness. The routing
            // fixtures create distinct PTYs, which go through the same lookup as live hooks.
            let harnessTTY = E2E.on ? controllingTTY(getpid()) : nil
            let ttys = pids.reduce(into: [pid_t: String]()) { ttys, pid in
                if let tty = controllingTTY(pid), tty != harnessTTY { ttys[pid] = tty }
            }
            DispatchQueue.main.async {
                let origins = Dictionary(uniqueKeysWithValues: pids.map {
                    ($0, Origin(tty: ttys[$0], app: regularApp(containing: $0)))
                })
                for (lookup, pid) in matches { lookup.complete(pid.flatMap { origins[$0] }) }
                if queuedOrigins.isEmpty { lookingUpOrigins = false }
                else { resolveOrigins() }
            }
        }
    }

    private static func clientPIDs(on server: UInt16) -> [UInt16: pid_t] {
        let arguments = ["-nP", "-a", "-i4TCP@127.0.0.1:\(server)", "-sTCP:ESTABLISHED", "-Fpn"]
        guard let output = commandOutput("/usr/sbin/lsof", arguments) else { return [:] }
        // lsof includes both sockets. Only lines directed to the listener are hook clients.
        let local = "n127.0.0.1:"
        let remote = "->127.0.0.1:\(server)"
        var clients: [UInt16: pid_t] = [:]
        var pid: pid_t?
        for field in output.split(separator: "\n") {
            if field.first == "p" { pid = pid_t(field.dropFirst()) }
            if let pid, field.hasPrefix(local), field.hasSuffix(remote),
               let port = UInt16(field.dropFirst(local.count).dropLast(remote.count)) {
                clients[port] = pid
            }
        }
        return clients
    }

    static func foregroundCodexTTYs() -> Set<String> {
        Set(allPIDs().filter { name($0) == "codex" }.compactMap { controllingTTY($0, foreground: true) })
    }

    static func iTermIdentity(tty: String, agent: Agent) -> ITermIdentity {
        guard agent == .codex || agent == .claude else { return .unavailable }
        let user = getuid()
        var found: String?
        for pid in allPIDs() where name(pid) == agent.rawValue {
            guard let info = processInfo(pid), info.pbi_uid == user, info.pbi_ruid == user,
                  controllingTTY(info, foreground: true) == tty else { continue }
            let identity = iTermEnvironmentIdentity(pid)
            guard let current = processInfo(pid), current.pbi_uid == user, current.pbi_ruid == user,
                  current.pbi_start_tvsec == info.pbi_start_tvsec, current.pbi_start_tvusec == info.pbi_start_tvusec,
                  controllingTTY(current, foreground: true) == tty else { continue }
            switch identity {
            case .exact(let value):
                if let found, found.caseInsensitiveCompare(value) != .orderedSame { return .ambiguous }
                found = value
            case .ambiguous:
                return .ambiguous
            case .unavailable:
                continue
            }
        }
        return found.map(ITermIdentity.exact) ?? .unavailable
    }

    private static func iTermEnvironmentIdentity(_ pid: pid_t) -> ITermIdentity {
        var mib = [CTL_KERN, KERN_PROCARGS2, pid]
        let mibCount = UInt32(mib.count)
        var size = 0
        let header = MemoryLayout<Int32>.size
        guard sysctl(&mib, mibCount, nil, &size, nil, 0) == 0, size > header, size <= Int(ARG_MAX) + header
        else { return .unavailable }
        let buffer = UnsafeMutableRawBufferPointer.allocate(byteCount: size, alignment: MemoryLayout<Int32>.alignment)
        defer {
            _ = memset_s(buffer.baseAddress, buffer.count, 0, buffer.count)
            buffer.deallocate()
        }
        guard sysctl(&mib, mibCount, buffer.baseAddress, &size, nil, 0) == 0, size > header, size <= buffer.count
        else { return .unavailable }
        return iTermEnvironmentIdentity(in: UnsafeRawBufferPointer(rebasing: buffer[..<size]))
    }

    private static func iTermEnvironmentIdentity(in bytes: UnsafeRawBufferPointer) -> ITermIdentity {
        let argc = Int(bytes.loadUnaligned(as: Int32.self))
        var offset = MemoryLayout<Int32>.size
        guard argc > 0, argc < bytes.count - offset else { return .unavailable }

        func nextField() -> Range<Int>? {
            guard let end = bytes[offset...].firstIndex(of: 0) else { return nil }
            defer { offset = end + 1 }
            return offset..<end
        }

        // KERN_PROCARGS2 puts the executable path and padding before argv.
        guard nextField() != nil else { return .unavailable }
        while offset < bytes.count, bytes[offset] == 0 { offset += 1 }
        for _ in 0..<argc {
            guard nextField() != nil else { return .unavailable }
        }

        let key = Array("ITERM_SESSION_ID=".utf8)
        var found: String?
        while let field = nextField(), !field.isEmpty {
            guard bytes[field].starts(with: key) else { continue }
            let value = bytes[(field.lowerBound + key.count)..<field.upperBound]
            guard value.count <= 80, let id = String(bytes: value, encoding: .ascii) else { continue }
            if let found, found.caseInsensitiveCompare(id) != .orderedSame { return .ambiguous }
            found = id
        }
        return found.map(ITermIdentity.exact) ?? .unavailable
    }

    private static func controllingTTY(_ pid: pid_t, foreground: Bool = false) -> String? {
        guard let info = processInfo(pid) else { return nil }
        return controllingTTY(info, foreground: foreground)
    }

    private static func controllingTTY(_ info: proc_bsdinfo, foreground: Bool) -> String? {
        guard info.e_tdev != UInt32.max, !foreground || info.pbi_pgid == info.e_tpgid else { return nil }
        var buffer = [CChar](repeating: 0, count: Int(MAXPATHLEN))
        let device = dev_t(bitPattern: info.e_tdev)
        guard devname_r(device, mode_t(S_IFCHR), &buffer, Int32(buffer.count)) != nil else { return nil }
        let name = String(cString: buffer)
        let suffix = name.dropFirst(4)
        guard name.hasPrefix("ttys"), !suffix.isEmpty, suffix.allSatisfy(\.isNumber) else { return nil }
        return "/dev/" + name
    }

    /// Fallback for sessions visible only in the transcript.
    static func app(running s: Session) -> NSRunningApplication? {
        if E2E.on { return nil }
        let names: Set<String> = s.agent == .claude ? ["claude"] : s.agent == .codex ? ["codex"] : []
        guard !names.isEmpty, !s.project.isEmpty else { return nil }
        for pid in allPIDs() where names.contains(name(pid)) && cwd(pid) == s.project {
            if let app = regularApp(containing: pid) { return app }
        }
        return nil
    }

    private static func regularApp(containing pid: pid_t) -> NSRunningApplication? {
        var candidate = pid
        while candidate > 1 {
            if let app = NSRunningApplication(processIdentifier: candidate), app.activationPolicy == .regular { return app }
            guard let info = processInfo(candidate) else { return nil }
            candidate = pid_t(info.pbi_ppid)
        }
        return nil
    }

    private static func allPIDs() -> [pid_t] {
        let count = proc_listallpids(nil, 0)
        guard count > 0 else { return [] }
        var pids = [pid_t](repeating: 0, count: Int(count) + 64)
        let n = proc_listallpids(&pids, Int32(pids.count * MemoryLayout<pid_t>.size))
        return Array(pids.prefix(Int(max(0, n))))
    }

    private static func name(_ pid: pid_t) -> String {
        var buf = [CChar](repeating: 0, count: 256)
        proc_name(pid, &buf, 256)
        return String(cString: buf)
    }

    private static func cwd(_ pid: pid_t) -> String? {
        var info = proc_vnodepathinfo()
        let size = Int32(MemoryLayout<proc_vnodepathinfo>.size)
        guard proc_pidinfo(pid, PROC_PIDVNODEPATHINFO, 0, &info, size) == size else { return nil }
        return withUnsafeBytes(of: info.pvi_cdir.vip_path) { String(cString: $0.bindMemory(to: CChar.self).baseAddress!) }
    }

    private static func processInfo(_ pid: pid_t) -> proc_bsdinfo? {
        var info = proc_bsdinfo()
        let size = Int32(MemoryLayout<proc_bsdinfo>.size)
        guard proc_pidinfo(pid, PROC_PIDTBSDINFO, 0, &info, size) == size else { return nil }
        return info
    }
}

/// CLI commands are local API calls. Bound their runtime so an unavailable iTerm
/// connection cannot stall later card clicks on the terminal queue.
private func iTermCLIOutput(_ executable: URL, _ arguments: [String]) -> Data? {
    let process = Process()
    let output = Pipe()
    let exited = DispatchSemaphore(value: 0)
    process.executableURL = executable
    process.arguments = arguments
    var environment = ProcessInfo.processInfo.environment
    for key in ["ITERM_SESSION_ID", "TERM_SESSION_ID", "TMUX", "TMUX_PANE"] { environment[key] = nil }
    process.environment = environment
    process.standardInput = FileHandle.nullDevice
    process.standardOutput = output
    process.standardError = FileHandle.nullDevice
    process.terminationHandler = { _ in exited.signal() }
    guard (try? process.run()) != nil else { return nil }
    defer { if process.isRunning { kill(process.processIdentifier, SIGKILL) } }

    let deadline = ProcessInfo.processInfo.systemUptime + 1.5
    let fd = output.fileHandleForReading.fileDescriptor
    var data = Data()
    var buffer = [UInt8](repeating: 0, count: 8192)
    while true {
        let remaining = deadline - ProcessInfo.processInfo.systemUptime
        guard remaining > 0 else { return nil }
        var descriptor = pollfd(fd: fd, events: Int16(POLLIN), revents: 0)
        guard poll(&descriptor, 1, Int32(ceil(remaining * 1000))) > 0,
              (descriptor.revents & Int16(POLLIN | POLLHUP)) != 0 else { return nil }
        let count = read(fd, &buffer, buffer.count)
        guard count >= 0, data.count + count <= 2 << 20 else { return nil }
        if count == 0 { break }
        data.append(contentsOf: buffer.prefix(count))
    }
    let remaining = max(0, deadline - ProcessInfo.processInfo.systemUptime)
    guard exited.wait(timeout: .now() + remaining) == .success, process.terminationStatus == 0 else { return nil }
    return data
}

/// Both callers run on a background queue.
private func commandOutput(_ executable: String, _ arguments: [String]) -> String? {
    let process = Process()
    let output = Pipe()
    process.executableURL = URL(fileURLWithPath: executable)
    process.arguments = arguments
    process.standardOutput = output
    process.standardError = FileHandle.nullDevice
    guard (try? process.run()) != nil else { return nil }
    let data = output.fileHandleForReading.readDataToEndOfFile()
    process.waitUntilExit()
    guard process.terminationStatus == 0 else { return nil }
    return String(data: data, encoding: .utf8)
}
