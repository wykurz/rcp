------------------------- MODULE RemoteSessionTrace --------------------------
(*
 * Trace-validation refinement wrapper for RemoteSession.tla.
 *
 * Drives RemoteSession's exact actions against a concrete sequence of events
 * observed from rcp's 3-host Turmoil simulations (rcp/tests/turmoil_three_host.rs).
 *
 * Every observed event advances `pc` by 1 and must match a legal transition of
 * RemoteSession. Minimal unobserved internal steps (DestStartConnect,
 * PeersConnect, DestRecvFallbackEndpoints, DestSendDone, MasterAbandonPeerGrace,
 * MasterRejectSourceReadiness, MasterRejectDestReadiness) fire deterministically
 * ONLY when required to enable the next observed event — never rescuing an
 * illegal wire order, premature grace cutoff, leaked tunnel, or false success.
 *
 * Checked with CHECK_DEADLOCK TRUE and all RemoteSession safety invariants:
 *   - An illegal or out-of-order event deadlocks before `pc = Len(Trace)`.
 *   - A truncated or non-terminating trace deadlocks at `pc = Len(Trace)`.
 *   - Every intermediate state must satisfy all 8 RemoteSession invariants.
 *)
EXTENDS RemoteSession, FiniteSets

CONSTANTS
  TraceMode,          \* "direct" | "master_ssh" | "auto_master"
  RequiredCancellation,  \* "none" | "source_timeout" | "destination_crash" | "bandwidth_wait"
  Trace               \* Sequence of event records: [op |-> ..., ok |-> ..., peer |-> ...]

VARIABLE pc

traceVars == <<vars, pc>>

TraceInit ==
  /\ Init
  /\ mode = TraceMode
  /\ pc = 0

ExpectedEnd(ok, peer) ==
  IF ok THEN "ok" ELSE IF peer THEN "err_post" ELSE "err_pre"

FutureSourceReceives(idx) ==
  Cardinality({i \in (idx + 1)..Len(Trace) :
    Trace[i].op \in {"MasterRecvSourceHello", "MasterRecvSourceResult"}})

FutureDestReceives(idx) ==
  Cardinality({i \in (idx + 1)..Len(Trace) :
    Trace[i].op \in {"MasterRecvDirectConnectFailed", "MasterRecvDestResult"}})

SourceReportsSuccessInTrace ==
  \E i \in 1..Len(Trace) : Trace[i].op = "SourceSendResult" /\ Trace[i].ok

CanSourceExitErr ==
  \/ srcState \in {"reported_ok", "reported_err"}
  \/ (SrcActive /\ (srcStdin = "closed" \/ ~srcLinkUp \/ ~srcStdoutOpen \/ mPhase = "crashed"))

CanDestExitErr ==
  \/ dstState \in {"reported_ok", "reported_err"}
  \/ (DstActive /\ (dstStdin = "closed" \/ ~dstLinkUp \/ ~dstStdoutOpen \/ mPhase = "crashed"))

(* Enable connection setup steps only when an observed event genuinely requires
   destination to have started connecting, resumed after fallback, or connected. *)
EnsureDestConnecting ==
  IF dstState = "ready" /\ dstStdin = "hello_sent"
  THEN DestStartConnect
  ELSE IF dstState = "waiting_fallback" /\ dstStdin = "fallback_sent"
  THEN DestRecvFallbackEndpoints
  ELSE FALSE

EnsurePeersConnected ==
  IF dstState = "ready" /\ dstStdin = "hello_sent"
  THEN DestStartConnect
  ELSE IF dstState = "waiting_fallback" /\ dstStdin = "fallback_sent"
  THEN DestRecvFallbackEndpoints
  ELSE IF ~srcPeerConn /\ srcState = "listening" /\ dstState = "connecting"
  THEN PeersConnect
  ELSE FALSE

Saw(op) == \E i \in 1..pc : Trace[i].op = op

SawBefore(first, second) ==
  /\ Saw(second)
  /\ \A j \in 1..pc : Trace[j].op = second => \E i \in 1..(j - 1) : Trace[i].op = first

(* A stalled opener's entry and drop are observations of separate Rust operations.
   The base model closes its opening tunnels atomically with receipt of the failure. *)
ObserveFallbackCancel ==
  /\ Saw("MasterStartFallbackSetup")
  /\ ~Saw("MasterCancelFallbackSetup")
  /\ ~Saw("MasterFallbackTunnelsOpened") /\ ~Saw("MasterFallbackTunnelsFailed")
  /\ mTunnels = "closed"
  /\ \/ /\ mPhase = "teardown" /\ mDstEnd = "abandoned" /\ mSrcEnd = "err_pre"
        /\ ~Saw("MasterCloseDestStdin")
     \/ /\ mPhase = "wait_peer" /\ mDstEnd = "lost" /\ mSrcEnd = "pending"
        /\ ~Saw("MasterCloseSourceStdin")
  /\ UNCHANGED vars

(* Positive end-to-end evidence for each mandatory workload. In particular the
   source-failure transition implicitly closes destination stdin in the base model;
   replay must also observe the surviving daemon's stdin actually close before exit. *)
CancellationWitness ==
  IF RequiredCancellation = "none" THEN TRUE ELSE
    /\ mPhase = "done_err" /\ srcState = "exited_err" /\ dstState = "exited_err"
    /\ CASE RequiredCancellation = "source_timeout" ->
              /\ Saw("MasterCancelFallbackSetup")
              /\ dstLinkUp /\ mSrcEnd = "err_pre" /\ mDstEnd = "abandoned"
              /\ SawBefore("MasterStartFallbackSetup", "SourceSendResult")
              /\ SawBefore("MasterCloseDestStdin", "DestExit")
         [] RequiredCancellation = "destination_crash" ->
              /\ Saw("MasterCancelFallbackSetup")
              /\ srcLinkUp /\ mDstEnd = "lost" /\ mSrcEnd = "abandoned"
              /\ SawBefore("MasterStartFallbackSetup", "DestExit")
              /\ SawBefore("DestExit", "BreakDestLink")
              /\ SawBefore("BreakDestLink", "MasterDestLost")
              /\ SawBefore("MasterCloseSourceStdin", "SourceExit")
         [] RequiredCancellation = "bandwidth_wait" ->
              \* This workload holds the peer link so only the master can cancel the sender.
              /\ srcLinkUp /\ ~destDone /\ ~Saw("DestSendResult")
              /\ mDstEnd = "lost" /\ mSrcEnd = "abandoned"
              /\ SawBefore("SourceWaitBandwidth", "DestExit")
              /\ SawBefore("DestExit", "BreakDestLink")
              /\ SawBefore("BreakDestLink", "MasterDestLost")
              /\ SawBefore("MasterDestLost", "MasterCloseSourceStdin")
              /\ SawBefore("MasterCloseSourceStdin", "SourceCancelBandwidthWait")
              /\ SawBefore("SourceCancelBandwidthWait", "SourceExit")
              /\ SawBefore("SourceExit", "MasterFinished")
         [] OTHER -> FALSE

(* Step matching one observed event at Trace[pc + 1].
   Returns TRUE with pc' = pc + 1 when the observed event fires directly, or
   TRUE with pc' = pc when a unique causally-preceding internal step is needed. *)
StepEvent(ev) ==
  CASE ev.op = "MasterSpawnSourceOk" ->
         MasterSpawnSourceOk /\ pc' = pc + 1
    [] ev.op = "MasterSpawnSourceFail" ->
         MasterSpawnSourceFail /\ pc' = pc + 1
    [] ev.op = "MasterSpawnDestOk" ->
         MasterSpawnDestOk /\ pc' = pc + 1
    [] ev.op = "MasterSpawnDestFailBeforeReady" ->
         MasterSpawnDestFailBeforeReady /\ pc' = pc + 1
    [] ev.op = "MasterRejectSourceReadiness" ->
         MasterRejectSourceReadiness /\ pc' = pc + 1
    [] ev.op = "MasterRejectDestReadiness" ->
         MasterRejectDestReadiness /\ pc' = pc + 1
    [] ev.op = "MasterSendSourceHello" ->
         MasterSendSourceHello /\ pc' = pc + 1
    [] ev.op = "MasterSendSourceHelloFail" ->
         MasterSendSourceHelloFail /\ pc' = pc + 1
    [] ev.op = "SourceSendHello" ->
         SourceSendHello /\ pc' = pc + 1
    [] ev.op = "MasterRecvSourceHello" ->
         MasterRecvSourceHello /\ pc' = pc + 1
    [] ev.op = "MasterOpenStartupTunnelsOk" ->
         MasterOpenStartupTunnelsOk /\ pc' = pc + 1
    [] ev.op = "MasterOpenStartupTunnelsFail" ->
         MasterOpenStartupTunnelsFail /\ pc' = pc + 1
    [] ev.op = "MasterSendDestHello" ->
         MasterSendDestHello /\ pc' = pc + 1
    [] ev.op = "MasterSendDestHelloFail" ->
         MasterSendDestHelloFail /\ pc' = pc + 1
    [] ev.op = "DestDirectConnectFailed" ->
         IF dstState = "ready" /\ dstStdin = "hello_sent"
         THEN DestStartConnect /\ UNCHANGED pc
         ELSE DestDirectConnectFailed /\ pc' = pc + 1
    [] ev.op = "MasterRecvDirectConnectFailed" ->
         /\ \/ MasterRecvDirectConnectFailed
            \/ MasterRecvDestDcfAfterSource
            \/ (mPhase = "fallback_opening" /\ Len(dstStdout) > 0
                /\ Head(dstStdout) = "DirectConnectFailed"
                /\ MasterDestEndedDuringFallback)
         /\ pc' = pc + 1
    [] ev.op = "MasterStartFallbackSetup" ->
         /\ mPhase = "fallback_opening" /\ mTunnels = "opening"
         /\ ~Saw("MasterStartFallbackSetup")
         /\ UNCHANGED vars /\ pc' = pc + 1
    [] ev.op = "MasterCancelFallbackSetup" ->
         ObserveFallbackCancel /\ pc' = pc + 1
    [] ev.op = "MasterFallbackTunnelsOpened" ->
         MasterFallbackTunnelsOpened /\ pc' = pc + 1
    [] ev.op = "MasterFallbackTunnelsFailed" ->
         MasterFallbackTunnelsFailed /\ pc' = pc + 1
    [] ev.op = "SourceWaitBandwidth" ->
         IF ~srcPeerConn THEN EnsurePeersConnected /\ UNCHANGED pc
         ELSE /\ srcState = "connected" /\ dstState = "connected" /\ ~destDone
              /\ ~Saw("SourceWaitBandwidth")
              /\ UNCHANGED vars /\ pc' = pc + 1
    [] ev.op = "SourceCancelBandwidthWait" ->
         /\ SrcActive /\ Saw("SourceWaitBandwidth") /\ ~Saw("SourceCancelBandwidthWait")
         /\ UNCHANGED vars /\ pc' = pc + 1
    [] ev.op = "SourceSendResult" ->
         IF ev.ok THEN
           IF ~srcPeerConn
           THEN EnsurePeersConnected /\ UNCHANGED pc
           ELSE IF ~destDone
           THEN DestSendDone /\ UNCHANGED pc
           ELSE SourceTransferSuccess /\ pc' = pc + 1
         ELSE IF ev.peer /\ ~srcPeerConn THEN
           EnsurePeersConnected /\ UNCHANGED pc
         ELSE
           /\ \/ (srcState = "ready" /\ srcStdin = "hello_sent" /\ ~ev.peer
                  /\ SourceFailBeforeHello)
              \/ (srcState \in {"listening", "connected"} /\ srcPeerConn = ev.peer
                  /\ SourceFail)
              \/ (SrcActive /\ (srcStdin = "closed" \/ ~srcLinkUp)
                  /\ srcPeerConn = ev.peer /\ SourceWatchdogCancel)
           /\ pc' = pc + 1
    [] ev.op = "DestSendResult" ->
         IF ev.ok THEN
           IF ~dstPeerConn
           THEN EnsurePeersConnected /\ UNCHANGED pc
           ELSE IF ~destDone
           THEN DestSendDone /\ UNCHANGED pc
           ELSE DestTransferSuccess /\ pc' = pc + 1
         ELSE IF ev.peer /\ ~dstPeerConn THEN
           EnsurePeersConnected /\ UNCHANGED pc
         ELSE IF ev.peer /\ ~destDone /\ SourceReportsSuccessInTrace THEN
           DestSendDone /\ UNCHANGED pc
         ELSE IF ~ev.peer /\ dstState = "ready" /\ dstStdin = "hello_sent" THEN
           DestStartConnect /\ UNCHANGED pc
         ELSE
           /\ \/ (dstState \in {"connecting", "waiting_fallback", "connected"}
                  /\ dstPeerConn = ev.peer /\ DestFail)
              \/ (DstActive /\ (dstStdin = "closed" \/ ~dstLinkUp)
                  /\ dstPeerConn = ev.peer /\ DestWatchdogCancel)
           /\ pc' = pc + 1
    [] ev.op = "MasterRecvSourceResult" ->
         LET want == ExpectedEnd(ev.ok, ev.peer) IN
         /\ \/ (MasterSourceFailBeforeHello /\ mSrcEnd' = want)
            \/ (MasterSourceEndedDuringFallback /\ mSrcEnd' = want)
            \/ (MasterRecvSourceFirst /\ mSrcEnd' = want)
            \/ (MasterRecvSourceSecond /\ mSrcEnd' = want)
         /\ pc' = pc + 1
    [] ev.op = "MasterRecvDestResult" ->
         LET want == ExpectedEnd(ev.ok, ev.peer) IN
         /\ \/ (MasterDestEndedDuringFallback /\ mDstEnd' = want)
            \/ (MasterRecvDestFirst /\ mDstEnd' = want)
            \/ (MasterRecvDestSecond /\ mDstEnd' = want)
         /\ pc' = pc + 1
    [] ev.op = "MasterSourceLost" ->
         /\ \/ (MasterSourceFailBeforeHello /\ mSrcEnd' = "lost")
            \/ (MasterSourceEndedDuringFallback /\ mSrcEnd' = "lost")
            \/ (MasterRecvSourceFirst /\ mSrcEnd' = "lost")
            \/ (MasterRecvSourceSecond /\ mSrcEnd' = "lost")
         /\ pc' = pc + 1
    [] ev.op = "MasterDestLost" ->
         /\ \/ (MasterDestEndedDuringFallback /\ mDstEnd' = "lost")
            \/ (MasterRecvDestFirst /\ mDstEnd' = "lost")
            \/ (MasterRecvDestSecond /\ mDstEnd' = "lost")
         /\ pc' = pc + 1
    [] ev.op = "MasterCloseSourceStdin" ->
         IF mPhase = "spawn_dst" THEN
           MasterRejectSourceReadiness /\ UNCHANGED pc
         ELSE IF mPhase = "send_src_hello" THEN
           MasterRejectDestReadiness /\ UNCHANGED pc
         ELSE IF mPhase = "send_dst_hello" /\ ~dstLinkUp THEN
           MasterSendDestHelloFail /\ UNCHANGED pc
         ELSE IF mPhase = "wait_peer" /\ mWaitPolicy = "grace" THEN
           MasterAbandonPeerGrace /\ UNCHANGED pc
         ELSE IF srcStdin = "closed" /\ mPhase = "teardown" THEN
           UNCHANGED vars /\ pc' = pc + 1
         ELSE
           MasterCloseSourceStdin /\ pc' = pc + 1
    [] ev.op = "MasterCloseDestStdin" ->
         IF mPhase = "send_src_hello" THEN
           MasterRejectDestReadiness /\ UNCHANGED pc
         ELSE IF mPhase = "send_dst_hello" /\ ~dstLinkUp THEN
           MasterSendDestHelloFail /\ UNCHANGED pc
         ELSE IF mPhase = "wait_peer" /\ mWaitPolicy = "grace" THEN
           MasterAbandonPeerGrace /\ UNCHANGED pc
         ELSE IF dstStdin = "closed" /\ mPhase = "teardown" THEN
           \* Already closed by MasterSourceEndedDuringFallback
           UNCHANGED vars /\ pc' = pc + 1
         ELSE
           MasterCloseDestStdin /\ pc' = pc + 1
    [] ev.op = "MasterCloseTunnels" ->
         IF mPhase = "teardown" /\ mTunnels = "closed" THEN
           \* Already closed atomically when fallback was cancelled or failed
           UNCHANGED vars /\ pc' = pc + 1
         ELSE IF mPhase = "crashed" /\ mTunnels = "closed" THEN
           \* Master crashed and dropped its foreground tunnel handle
           UNCHANGED vars /\ pc' = pc + 1
         ELSE
           MasterCloseTunnels /\ pc' = pc + 1
    [] ev.op = "SourceExit" ->
         IF ev.ok THEN
           SourceExitOk /\ pc' = pc + 1
         ELSE IF FutureSourceReceives(pc + 1) < Len(srcStdout) \/ ~CanSourceExitErr THEN
           SourceCrash /\ Len(srcStdout') = FutureSourceReceives(pc + 1) /\ pc' = pc + 1
         ELSE
           SourceExitErr /\ pc' = pc + 1
    [] ev.op = "DestExit" ->
         IF ev.ok THEN
           DestExitOk /\ pc' = pc + 1
         ELSE IF FutureDestReceives(pc + 1) < Len(dstStdout) \/ ~CanDestExitErr THEN
           DestCrash /\ Len(dstStdout') = FutureDestReceives(pc + 1) /\ pc' = pc + 1
         ELSE
           DestExitErr /\ pc' = pc + 1
    [] ev.op = "MasterFinished" ->
         IF mPhase = "done_err" /\ ~ev.ok THEN
           UNCHANGED vars /\ pc' = pc + 1
         ELSE IF mPhase = "teardown" THEN
           /\ MasterFinishTeardown
           /\ mPhase' = IF ev.ok THEN "done_ok" ELSE "done_err"
           /\ pc' = pc + 1
         ELSE FALSE
    [] ev.op = "MasterCrash" ->
         MasterCrash /\ pc' = pc + 1
    [] ev.op = "BreakSourceLink" ->
         IF ~srcLinkUp /\ ~srcStdoutOpen THEN
           \* Master's ServerAlive timeout observed a link already severed by SourceCrash
           UNCHANGED vars /\ pc' = pc + 1
         ELSE
           BreakSourceLink /\ Len(srcStdout') = FutureSourceReceives(pc + 1) /\ pc' = pc + 1
    [] ev.op = "BreakDestLink" ->
         IF ~dstLinkUp /\ ~dstStdoutOpen THEN
           \* Master's ServerAlive timeout observed a link already severed by DestCrash
           UNCHANGED vars /\ pc' = pc + 1
         ELSE
           BreakDestLink /\ Len(dstStdout') = FutureDestReceives(pc + 1) /\ pc' = pc + 1
    [] OTHER -> FALSE

TraceNext ==
  \/ (pc < Len(Trace) /\ StepEvent(Trace[pc + 1]))
  \/ (pc = Len(Trace) /\ Terminated /\ UNCHANGED traceVars)

TraceAccepted == pc = Len(Trace) => Terminated /\ CancellationWitness

=============================================================================
