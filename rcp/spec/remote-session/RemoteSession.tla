---------------------------- MODULE RemoteSession ----------------------------
(*
 * Formal TLA+ specification of the rcp 3-host remote copy session lifecycle
 * (Master <-> Source rcpd <-> Destination rcpd), corresponding to
 * docs/remote_protocol.md (§1.2, §1.3, §2.1, §6.3, §7.7) and implemented by
 * rcp/src/master_session.rs and rcp/src/daemon_session.rs.
 *
 * Models:
 *   - Sequential daemon bootstrap (RCP_READY / RCP_ERROR / F,E & encryption checks)
 *   - Control handshake ordering (MasterHello::Source -> SourceMasterHello ->
 *     optional startup SSH tunnels -> MasterHello::Destination)
 *   - Master-managed --remote-transport=auto SSH fallback (DirectConnectFailed ->
 *     open_tunnels -> SshFallbackEndpoints) including cancellation when source or
 *     destination terminates mid-fallback
 *   - Dual-daemon error attribution and peer_connected-gated wait policy
 *     (full wait for Success or post-connect Failure; bounded grace cutoff for
 *     pre-connect Failure or lost channel)
 *   - Post-copy daemon exit-status checks (a daemon exit error fails an otherwise
 *     successful copy)
 *   - Master crash and control-link partition watchdog unwinding (no orphaned daemons
 *     or leaked tunnels)
 *)
EXTENDS Naturals, Sequences

VARIABLES
  mode,          \* "direct" | "master_ssh" | "auto_master"
  mPhase,        \* Master orchestration phase
  mSrcEnd,       \* Master's observed terminal state for source
  mDstEnd,       \* Master's observed terminal state for destination
  mWaitPolicy,   \* "none" | "full" | "grace"
  mTunnels,      \* "none" | "opening" | "open" | "closed"
  fallbackUsed,  \* BOOLEAN: at most one master-managed SSH fallback per session

  srcStdin,      \* "none" | "open" | "hello_sent" | "closed"
  dstStdin,      \* "none" | "open" | "hello_sent" | "fallback_sent" | "closed"
  srcStdout,     \* Sequence of control frames in flight: Source -> Master
  dstStdout,     \* Sequence of control frames in flight: Destination -> Master
  srcStdoutOpen, \* BOOLEAN: FALSE after source exits or control link breaks
  dstStdoutOpen, \* BOOLEAN: FALSE after destination exits or control link breaks
  srcLinkUp,     \* BOOLEAN: FALSE once Master <-> Source SSH link partitions
  dstLinkUp,     \* BOOLEAN: FALSE once Master <-> Destination SSH link partitions

  srcState,      \* Source rcpd lifecycle state
  dstState,      \* Destination rcpd lifecycle state
  srcHelloSent,  \* BOOLEAN: source sent SourceMasterHello
  srcPeerConn,   \* BOOLEAN: source peer_connected latch
  dstPeerConn,   \* BOOLEAN: destination peer_connected latch
  destDone       \* BOOLEAN: DestinationDone sent on Source<->Destination control

vars == <<
  mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels, fallbackUsed,
  srcStdin, dstStdin, srcStdout, dstStdout, srcStdoutOpen, dstStdoutOpen,
  srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn,
  dstPeerConn, destDone
>>

Modes == {"direct", "master_ssh", "auto_master"}
MasterPhases == {
  "init", "spawn_dst", "send_src_hello", "wait_src_hello",
  "open_startup_tunnels", "send_dst_hello", "running",
  "fallback_opening", "wait_peer", "teardown",
  "done_ok", "done_err", "crashed"
}
DaemonEnds == {"pending", "ok", "err_pre", "err_post", "lost", "abandoned"}
WaitPolicies == {"none", "full", "grace"}
TunnelStates == {"none", "opening", "open", "closed"}
SrcStdinStates == {"none", "open", "hello_sent", "closed"}
DstStdinStates == {"none", "open", "hello_sent", "fallback_sent", "closed"}
SrcFrames == {"SourceHello", "ResOk", "ResErrPre", "ResErrPost"}
DstFrames == {"DirectConnectFailed", "ResOk", "ResErrPre", "ResErrPost"}
ResultFrames == {"ResOk", "ResErrPre", "ResErrPost"}
SrcStates == {
  "none", "ready", "listening", "connected",
  "reported_ok", "reported_err", "exited_ok", "exited_err"
}
DstStates == {
  "none", "ready", "connecting", "waiting_fallback", "connected",
  "reported_ok", "reported_err", "exited_ok", "exited_err"
}

FrameToEnd(f) ==
  CASE f = "ResOk"      -> "ok"
    [] f = "ResErrPre"  -> "err_pre"
    [] f = "ResErrPost" -> "err_post"

PeerWaitPolicy(end) ==
  IF end \in {"ok", "err_post"} THEN "full" ELSE "grace"

CloseIfOpen(t) ==
  IF t \in {"opening", "open"} THEN "closed" ELSE t

CloseIfSpawned(s) ==
  IF s = "none" THEN "none" ELSE "closed"

SrcActive == srcState \in {"ready", "listening", "connected"}
DstActive == dstState \in {"ready", "connecting", "waiting_fallback", "connected"}
SrcExited == srcState \in {"exited_ok", "exited_err"}
DstExited == dstState \in {"exited_ok", "exited_err"}

MasterTerminal == mPhase \in {"done_ok", "done_err", "crashed"}
Terminated ==
  /\ MasterTerminal
  /\ srcState \in {"none", "exited_ok", "exited_err"}
  /\ dstState \in {"none", "exited_ok", "exited_err"}
  /\ mTunnels \in {"none", "closed"}

-----------------------------------------------------------------------------
\* Initial state

Init ==
  /\ mode \in Modes
  /\ mPhase = "init"
  /\ mSrcEnd = "pending"
  /\ mDstEnd = "pending"
  /\ mWaitPolicy = "none"
  /\ mTunnels = "none"
  /\ fallbackUsed = FALSE
  /\ srcStdin = "none"
  /\ dstStdin = "none"
  /\ srcStdout = <<>>
  /\ dstStdout = <<>>
  /\ srcStdoutOpen = FALSE
  /\ dstStdoutOpen = FALSE
  /\ srcLinkUp = TRUE
  /\ dstLinkUp = TRUE
  /\ srcState = "none"
  /\ dstState = "none"
  /\ srcHelloSent = FALSE
  /\ srcPeerConn = FALSE
  /\ dstPeerConn = FALSE
  /\ destDone = FALSE

-----------------------------------------------------------------------------
\* Phase 1: Daemon bootstrap and readiness validation

MasterSpawnSourceOk ==
  /\ mPhase = "init"
  /\ mPhase' = "spawn_dst"
  /\ srcState' = "ready"
  /\ srcStdin' = "open"
  /\ srcStdoutOpen' = TRUE
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, dstStdin, srcStdout, dstStdout, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterSpawnSourceFail ==
  /\ mPhase = "init"
  /\ mPhase' = "done_err"
  /\ srcState' = "exited_err"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterSpawnDestOk ==
  /\ mPhase = "spawn_dst"
  /\ mPhase' = "send_src_hello"
  /\ dstState' = "ready"
  /\ dstStdin' = "open"
  /\ dstStdoutOpen' = TRUE
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, srcStdout, dstStdout, srcStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Destination refused startup (RCP_ERROR), emitted invalid stderr, or timed out
   before readiness: source was already ready and must be unwound cleanly. *)
MasterSpawnDestFailBeforeReady ==
  /\ mPhase = "spawn_dst"
  /\ mPhase' = "teardown"
  /\ dstState' = "exited_err"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

(* Source emitted RCP_READY whose encryption mode violates master policy;
   master unwinds source before spawning destination. *)
MasterRejectSourceReadiness ==
  /\ mPhase = "spawn_dst"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Master rejects destination readiness after spawn_rcpd returned Ok. *)
MasterRejectDestReadiness ==
  /\ mPhase = "send_src_hello"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Phase 2: Handshake (MasterHello::Source -> SourceMasterHello -> MasterHello::Destination)

MasterSendSourceHello ==
  /\ mPhase = "send_src_hello"
  /\ srcStdin = "open"
  /\ mPhase' = "wait_src_hello"
  /\ srcStdin' = "hello_sent"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

(* Writing MasterHello::Source fails if source stdin already closed/broke. *)
MasterSendSourceHelloFail ==
  /\ mPhase = "send_src_hello"
  /\ (srcStdin = "closed" \/ ~srcLinkUp)
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

SourceSendHello ==
  /\ srcState = "ready"
  /\ srcStdin = "hello_sent"
  /\ srcState' = "listening"
  /\ srcHelloSent' = TRUE
  /\ srcStdout' = IF srcStdoutOpen THEN Append(srcStdout, "SourceHello") ELSE srcStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcPeerConn, dstPeerConn, destDone>>

SourceFailBeforeHello ==
  /\ srcState = "ready"
  /\ srcStdin = "hello_sent"
  /\ srcState' = "reported_err"
  /\ srcStdout' = IF srcStdoutOpen THEN Append(srcStdout, "ResErrPre") ELSE srcStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterRecvSourceHello ==
  /\ mPhase = "wait_src_hello"
  /\ Len(srcStdout) > 0
  /\ Head(srcStdout) = "SourceHello"
  /\ srcStdout' = Tail(srcStdout)
  /\ mPhase' = IF mode = "master_ssh" THEN "open_startup_tunnels" ELSE "send_dst_hello"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterSourceFailBeforeHello ==
  /\ mPhase = "wait_src_hello"
  /\ \/ /\ Len(srcStdout) > 0
        /\ Head(srcStdout) \in ResultFrames
        /\ mSrcEnd' = FrameToEnd(Head(srcStdout))
        /\ srcStdout' = Tail(srcStdout)
     \/ /\ Len(srcStdout) = 0
        /\ ~srcStdoutOpen
        /\ mSrcEnd' = "lost"
        /\ UNCHANGED srcStdout
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mDstEnd, mWaitPolicy, mTunnels, fallbackUsed,
                 srcStdin, dstStdin, dstStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterOpenStartupTunnelsOk ==
  /\ mPhase = "open_startup_tunnels"
  /\ mTunnels' = "open"
  /\ mPhase' = "send_dst_hello"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterOpenStartupTunnelsFail ==
  /\ mPhase = "open_startup_tunnels"
  /\ mTunnels' = "closed"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterSendDestHello ==
  /\ mPhase = "send_dst_hello"
  /\ dstStdin = "open"
  /\ mPhase' = "running"
  /\ dstStdin' = "hello_sent"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

(* Writing MasterHello::Destination fails if destination stdin already broke. *)
MasterSendDestHelloFail ==
  /\ mPhase = "send_dst_hello"
  /\ (dstStdin = "closed" \/ ~dstLinkUp)
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Phase 3: Source <-> Destination connection, auto fallback, and transfer

DestStartConnect ==
  /\ dstState = "ready"
  /\ dstStdin = "hello_sent"
  /\ dstState' = "connecting"
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

PeersConnect ==
  /\ srcState = "listening"
  /\ dstState = "connecting"
  /\ srcState' = "connected"
  /\ dstState' = "connected"
  /\ srcPeerConn' = TRUE
  /\ dstPeerConn' = TRUE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcHelloSent, destDone>>

DestDirectConnectFailed ==
  /\ mode = "auto_master"
  /\ ~fallbackUsed
  /\ dstState = "connecting"
  /\ dstStdin = "hello_sent"
  /\ dstState' = "waiting_fallback"
  /\ dstStdout' = IF dstStdoutOpen THEN Append(dstStdout, "DirectConnectFailed") ELSE dstStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterRecvDirectConnectFailed ==
  /\ mPhase = "running"
  /\ mode = "auto_master"
  /\ ~fallbackUsed
  /\ Len(dstStdout) > 0
  /\ Head(dstStdout) = "DirectConnectFailed"
  /\ dstStdout' = Tail(dstStdout)
  /\ mPhase' = "fallback_opening"
  /\ mTunnels' = "opening"
  /\ fallbackUsed' = TRUE
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, srcStdin,
                 dstStdin, srcStdout, srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState,
                 dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterFallbackTunnelsOpened ==
  /\ mPhase = "fallback_opening"
  /\ dstStdin = "hello_sent"
  /\ mTunnels' = "open"
  /\ dstStdin' = "fallback_sent"
  /\ mPhase' = "running"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdin, srcStdout, dstStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Fallback tunnels opened, but writing SshFallbackEndpoints failed because
   the destination control link already broke (master_session.rs:1154-1159). *)
MasterFallbackSendFail ==
  /\ mPhase = "fallback_opening"
  /\ ~dstLinkUp
  /\ mTunnels' = "open"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterFallbackTunnelsFailed ==
  /\ mPhase = "fallback_opening"
  /\ mTunnels' = "closed"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

DestRecvFallbackEndpoints ==
  /\ dstState = "waiting_fallback"
  /\ dstStdin = "fallback_sent"
  /\ dstState' = "connecting"
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

(* Source finishes while master is opening fallback tunnels: cancel tunnels,
   close destination stdin immediately, and settle without waiting for dest. *)
MasterSourceEndedDuringFallback ==
  /\ mPhase = "fallback_opening"
  /\ \/ /\ Len(srcStdout) > 0
        /\ Head(srcStdout) \in ResultFrames
        /\ mSrcEnd' = FrameToEnd(Head(srcStdout))
        /\ srcStdout' = Tail(srcStdout)
     \/ /\ Len(srcStdout) = 0
        /\ ~srcStdoutOpen
        /\ mSrcEnd' = "lost"
        /\ UNCHANGED srcStdout
  /\ mDstEnd' = "abandoned"
  /\ mTunnels' = "closed"
  /\ dstStdin' = "closed"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mWaitPolicy, fallbackUsed, srcStdin, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Destination reports a result or drops stdout while master is opening
   fallback tunnels: cancel tunnels and wait out source per peer_wait. *)
MasterDestEndedDuringFallback ==
  /\ mPhase = "fallback_opening"
  /\ \/ /\ Len(dstStdout) > 0
        /\ Head(dstStdout) \in ResultFrames
        /\ mDstEnd' = FrameToEnd(Head(dstStdout))
        /\ dstStdout' = Tail(dstStdout)
     \/ /\ Len(dstStdout) > 0
        /\ Head(dstStdout) = "DirectConnectFailed"
        /\ mDstEnd' = "lost"
        /\ dstStdout' = Tail(dstStdout)
     \/ /\ Len(dstStdout) = 0
        /\ ~dstStdoutOpen
        /\ mDstEnd' = "lost"
        /\ UNCHANGED dstStdout
  /\ mTunnels' = "closed"
  /\ mWaitPolicy' = PeerWaitPolicy(mDstEnd')
  /\ mPhase' = "wait_peer"
  /\ UNCHANGED <<mode, mSrcEnd, fallbackUsed, srcStdin, dstStdin,
                 srcStdout, srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Phase 4: Daemon operation completion, failure, watchdogs, and process exit

(* Destination sends DestinationDone on the Source<->Destination control stream.
   Source may then report RcpdResult::Success concurrently with Destination. *)
DestSendDone ==
  /\ dstState = "connected"
  /\ srcPeerConn
  /\ dstPeerConn
  /\ ~destDone
  /\ destDone' = TRUE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn>>

DestTransferSuccess ==
  /\ dstState = "connected"
  /\ destDone
  /\ dstState' = "reported_ok"
  /\ dstStdout' = IF dstStdoutOpen THEN Append(dstStdout, "ResOk") ELSE dstStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

SourceTransferSuccess ==
  /\ srcState = "connected"
  /\ destDone
  /\ srcState' = "reported_ok"
  /\ srcStdout' = IF srcStdoutOpen THEN Append(srcStdout, "ResOk") ELSE srcStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

SourceFail ==
  /\ srcState \in {"listening", "connected"}
  /\ srcState' = "reported_err"
  /\ srcStdout' =
       IF srcStdoutOpen
       THEN Append(srcStdout, IF srcPeerConn THEN "ResErrPost" ELSE "ResErrPre")
       ELSE srcStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

DestFail ==
  /\ dstState \in {"connecting", "waiting_fallback", "connected"}
  /\ dstState' = "reported_err"
  /\ dstStdout' =
       IF dstStdoutOpen
       THEN Append(dstStdout, IF dstPeerConn THEN "ResErrPost" ELSE "ResErrPre")
       ELSE dstStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Stdin EOF or keepalive silence cancels any active daemon through its normal
   return path so strict-mode lockdown guards run and no orphan remains. *)
SourceWatchdogCancel ==
  /\ SrcActive
  /\ (srcStdin = "closed" \/ ~srcLinkUp)
  /\ srcState' = "reported_err"
  /\ srcStdout' =
       IF srcStdoutOpen
       THEN Append(srcStdout, IF srcPeerConn THEN "ResErrPost" ELSE "ResErrPre")
       ELSE srcStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

DestWatchdogCancel ==
  /\ DstActive
  /\ (dstStdin = "closed" \/ ~dstLinkUp)
  /\ dstState' = "reported_err"
  /\ dstStdout' =
       IF dstStdoutOpen
       THEN Append(dstStdout, IF dstPeerConn THEN "ResErrPost" ELSE "ResErrPre")
       ELSE dstStdout
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

SourceExitOk ==
  /\ srcState = "reported_ok"
  /\ srcState' = "exited_ok"
  /\ srcStdoutOpen' = FALSE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* A daemon that reported Success can still exit non-zero (e.g., failing to
   write a --timings artifact); a daemon that reported Failure or was cancelled
   by stdin closure / link break / master crash may exit non-zero directly
   without writing a result frame (daemon_session.rs drops stdout_writer_task
   when stdin closes). *)
SourceExitErr ==
  /\ \/ srcState \in {"reported_ok", "reported_err"}
     \/ (SrcActive /\ (srcStdin = "closed" \/ ~srcLinkUp \/ ~srcStdoutOpen \/ mPhase = "crashed"))
  /\ srcState' = "exited_err"
  /\ srcStdoutOpen' = FALSE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

DestExitOk ==
  /\ dstState = "reported_ok"
  /\ dstState' = "exited_ok"
  /\ dstStdoutOpen' = FALSE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

DestExitErr ==
  /\ \/ dstState \in {"reported_ok", "reported_err"}
     \/ (DstActive /\ (dstStdin = "closed" \/ ~dstLinkUp \/ ~dstStdoutOpen \/ mPhase = "crashed"))
  /\ dstState' = "exited_err"
  /\ dstStdoutOpen' = FALSE
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, srcLinkUp, dstLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Phase 5: Master settlement, peer_wait grace vs full wait, and teardown

MasterRecvSourceFirst ==
  /\ mPhase = "running"
  /\ \/ /\ Len(srcStdout) > 0
        /\ Head(srcStdout) \in ResultFrames
        /\ mSrcEnd' = FrameToEnd(Head(srcStdout))
        /\ srcStdout' = Tail(srcStdout)
     \/ /\ Len(srcStdout) = 0
        /\ ~srcStdoutOpen
        /\ mSrcEnd' = "lost"
        /\ UNCHANGED srcStdout
  /\ mWaitPolicy' = PeerWaitPolicy(mSrcEnd')
  /\ mPhase' = "wait_peer"
  /\ UNCHANGED <<mode, mDstEnd, mTunnels, fallbackUsed, srcStdin,
                 dstStdin, dstStdout, srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState,
                 dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterRecvDestFirst ==
  /\ mPhase = "running"
  /\ \/ /\ Len(dstStdout) > 0
        /\ Head(dstStdout) \in ResultFrames
        /\ mDstEnd' = FrameToEnd(Head(dstStdout))
        /\ dstStdout' = Tail(dstStdout)
     \/ /\ Len(dstStdout) = 0
        /\ ~dstStdoutOpen
        /\ mDstEnd' = "lost"
        /\ UNCHANGED dstStdout
  /\ mWaitPolicy' = PeerWaitPolicy(mDstEnd')
  /\ mPhase' = "wait_peer"
  /\ UNCHANGED <<mode, mSrcEnd, mTunnels, fallbackUsed, srcStdin,
                 dstStdin, srcStdout, srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState,
                 dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterRecvSourceSecond ==
  /\ mPhase = "wait_peer"
  /\ mSrcEnd = "pending"
  /\ \/ /\ Len(srcStdout) > 0
        /\ Head(srcStdout) \in ResultFrames
        /\ mSrcEnd' = FrameToEnd(Head(srcStdout))
        /\ srcStdout' = Tail(srcStdout)
     \/ /\ Len(srcStdout) = 0
        /\ ~srcStdoutOpen
        /\ mSrcEnd' = "lost"
        /\ UNCHANGED srcStdout
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mDstEnd, mWaitPolicy, mTunnels, fallbackUsed,
                 srcStdin, dstStdin, dstStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterRecvDestSecond ==
  /\ mPhase = "wait_peer"
  /\ mDstEnd = "pending"
  /\ \/ /\ Len(dstStdout) > 0
        /\ Head(dstStdout) \in ResultFrames
        /\ mDstEnd' = FrameToEnd(Head(dstStdout))
        /\ dstStdout' = Tail(dstStdout)
     \/ /\ Len(dstStdout) = 0
        /\ ~dstStdoutOpen
        /\ mDstEnd' = "lost"
        /\ UNCHANGED dstStdout
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mWaitPolicy, mTunnels, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Destination sends DirectConnectFailed after source already ended. *)
MasterRecvDestDcfAfterSource ==
  /\ mPhase = "wait_peer"
  /\ mDstEnd = "pending"
  /\ Len(dstStdout) > 0
  /\ Head(dstStdout) = "DirectConnectFailed"
  /\ dstStdout' = Tail(dstStdout)
  /\ mDstEnd' = IF mSrcEnd = "ok" THEN "lost" ELSE "abandoned"
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mSrcEnd, mWaitPolicy, mTunnels, fallbackUsed,
                 srcStdin, dstStdin, srcStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

(* Bounded peer-failure grace timeout: enabled ONLY when the first daemon ended
   with pre-connect failure or lost channel — NEVER after Success or a
   post-connect Failure whose peer holds partial copy counts. *)
MasterAbandonPeerGrace ==
  /\ mPhase = "wait_peer"
  /\ mWaitPolicy = "grace"
  /\ IF mSrcEnd = "pending"
     THEN /\ mSrcEnd' = "abandoned"
          /\ UNCHANGED mDstEnd
     ELSE /\ mDstEnd' = "abandoned"
          /\ UNCHANGED mSrcEnd
  /\ mPhase' = "teardown"
  /\ UNCHANGED <<mode, mWaitPolicy, mTunnels, fallbackUsed, srcStdin,
                 dstStdin, srcStdout, dstStdout, srcStdoutOpen, dstStdoutOpen,
                 srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterCloseSourceStdin ==
  /\ mPhase = "teardown"
  /\ srcStdin \in {"open", "hello_sent"}
  /\ srcStdin' = "closed"
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, dstStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterCloseDestStdin ==
  /\ mPhase = "teardown"
  /\ dstStdin \in {"open", "hello_sent", "fallback_sent"}
  /\ dstStdin' = "closed"
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, srcStdout, dstStdout, srcStdoutOpen,
                 dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

MasterCloseTunnels ==
  /\ mPhase = "teardown"
  /\ mTunnels \in {"opening", "open"}
  /\ mTunnels' = "closed"
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

MasterFinishTeardown ==
  /\ mPhase = "teardown"
  /\ srcStdin = "closed"
  /\ dstStdin \in {"none", "closed"}
  /\ mTunnels \in {"none", "closed"}
  /\ SrcExited
  /\ dstState \in {"none", "exited_ok", "exited_err"}
  /\ mPhase' =
       IF mSrcEnd = "ok" /\ mDstEnd = "ok" /\ srcState = "exited_ok" /\ dstState = "exited_ok"
       THEN "done_ok"
       ELSE "done_err"
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, dstStdout,
                 srcStdoutOpen, dstStdoutOpen, srcLinkUp, dstLinkUp, srcState, dstState,
                 srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Fault injection: master/daemon crashes and SSH control-link partitions

MasterCrash ==
  /\ ~MasterTerminal
  /\ mPhase # "init"
  /\ mPhase' = "crashed"
  /\ srcStdin' = CloseIfSpawned(srcStdin)
  /\ dstStdin' = CloseIfSpawned(dstStdin)
  /\ mTunnels' = CloseIfOpen(mTunnels)
  /\ srcStdoutOpen' = FALSE
  /\ dstStdoutOpen' = FALSE
  /\ srcLinkUp' = FALSE
  /\ dstLinkUp' = FALSE
  /\ UNCHANGED <<mode, mSrcEnd, mDstEnd, mWaitPolicy, fallbackUsed,
                 srcStdout, dstStdout, srcState, dstState, srcHelloSent,
                 srcPeerConn, dstPeerConn, destDone>>

BreakSourceLink ==
  /\ ~MasterTerminal
  /\ srcLinkUp
  /\ (srcStdoutOpen \/ Len(srcStdout) > 0)
  /\ srcLinkUp' = FALSE
  /\ srcStdoutOpen' = FALSE
  /\ \E k \in 0..Len(srcStdout) : srcStdout' = SubSeq(srcStdout, 1, k)
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, dstStdoutOpen,
                 dstLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

BreakDestLink ==
  /\ ~MasterTerminal
  /\ dstLinkUp
  /\ (dstStdoutOpen \/ Len(dstStdout) > 0)
  /\ dstLinkUp' = FALSE
  /\ dstStdoutOpen' = FALSE
  /\ \E k \in 0..Len(dstStdout) : dstStdout' = SubSeq(dstStdout, 1, k)
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 srcLinkUp, srcState, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

SourceCrash ==
  /\ srcState \in {"ready", "listening", "connected", "reported_ok", "reported_err"}
  /\ srcState' = "exited_err"
  /\ srcStdoutOpen' = FALSE
  /\ srcLinkUp' = FALSE
  /\ \E k \in 0..Len(srcStdout) : srcStdout' = SubSeq(srcStdout, 1, k)
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, dstStdout, dstStdoutOpen,
                 dstLinkUp, dstState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

DestCrash ==
  /\ dstState \in {"ready", "connecting", "waiting_fallback", "connected",
                   "reported_ok", "reported_err"}
  /\ dstState' = "exited_err"
  /\ dstStdoutOpen' = FALSE
  /\ dstLinkUp' = FALSE
  /\ \E k \in 0..Len(dstStdout) : dstStdout' = SubSeq(dstStdout, 1, k)
  /\ UNCHANGED <<mode, mPhase, mSrcEnd, mDstEnd, mWaitPolicy, mTunnels,
                 fallbackUsed, srcStdin, dstStdin, srcStdout, srcStdoutOpen,
                 srcLinkUp, srcState, srcHelloSent, srcPeerConn, dstPeerConn, destDone>>

-----------------------------------------------------------------------------
\* Complete next-state relation (stuttering permitted only once terminated)

ProgressNext ==
  \/ MasterSpawnSourceOk
  \/ MasterSpawnSourceFail
  \/ MasterSpawnDestOk
  \/ MasterSpawnDestFailBeforeReady
  \/ MasterRejectSourceReadiness
  \/ MasterRejectDestReadiness
  \/ MasterSendSourceHello
  \/ MasterSendSourceHelloFail
  \/ SourceSendHello
  \/ SourceFailBeforeHello
  \/ MasterRecvSourceHello
  \/ MasterSourceFailBeforeHello
  \/ MasterOpenStartupTunnelsOk
  \/ MasterOpenStartupTunnelsFail
  \/ MasterSendDestHello
  \/ MasterSendDestHelloFail
  \/ DestStartConnect
  \/ PeersConnect
  \/ DestDirectConnectFailed
  \/ MasterRecvDirectConnectFailed
  \/ MasterFallbackTunnelsOpened
  \/ MasterFallbackSendFail
  \/ MasterFallbackTunnelsFailed
  \/ DestRecvFallbackEndpoints
  \/ MasterSourceEndedDuringFallback
  \/ MasterDestEndedDuringFallback
  \/ DestSendDone
  \/ DestTransferSuccess
  \/ SourceTransferSuccess
  \/ SourceFail
  \/ DestFail
  \/ SourceWatchdogCancel
  \/ DestWatchdogCancel
  \/ SourceExitOk
  \/ SourceExitErr
  \/ DestExitOk
  \/ DestExitErr
  \/ MasterRecvSourceFirst
  \/ MasterRecvDestFirst
  \/ MasterRecvSourceSecond
  \/ MasterRecvDestSecond
  \/ MasterRecvDestDcfAfterSource
  \/ MasterAbandonPeerGrace
  \/ MasterCloseSourceStdin
  \/ MasterCloseDestStdin
  \/ MasterCloseTunnels
  \/ MasterFinishTeardown

FaultNext ==
  \/ MasterCrash
  \/ BreakSourceLink
  \/ BreakDestLink
  \/ SourceCrash
  \/ DestCrash

Next ==
  \/ ProgressNext
  \/ FaultNext
  \/ (Terminated /\ UNCHANGED vars)

(* Weak fairness applies ONLY to ProgressNext (not faults): faults are never
   required to fire to rescue a wedged state. *)
Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
  /\ mode \in Modes
  /\ mPhase \in MasterPhases
  /\ mSrcEnd \in DaemonEnds
  /\ mDstEnd \in DaemonEnds
  /\ mWaitPolicy \in WaitPolicies
  /\ mTunnels \in TunnelStates
  /\ fallbackUsed \in BOOLEAN
  /\ srcStdin \in SrcStdinStates
  /\ dstStdin \in DstStdinStates
  /\ \A i \in 1..Len(srcStdout) : srcStdout[i] \in SrcFrames
  /\ \A i \in 1..Len(dstStdout) : dstStdout[i] \in DstFrames
  /\ srcStdoutOpen \in BOOLEAN
  /\ dstStdoutOpen \in BOOLEAN
  /\ srcLinkUp \in BOOLEAN
  /\ dstLinkUp \in BOOLEAN
  /\ srcState \in SrcStates
  /\ dstState \in DstStates
  /\ srcHelloSent \in BOOLEAN
  /\ srcPeerConn \in BOOLEAN
  /\ dstPeerConn \in BOOLEAN
  /\ destDone \in BOOLEAN

(* Handshake ordering: MasterHello::Source only after both daemons are ready;
   MasterHello::Destination only after SourceMasterHello (and startup tunnels
   when mode = master_ssh). *)
HandshakeOrder ==
  /\ (srcStdin = "hello_sent" => srcState # "none" /\ dstState # "none")
  /\ (dstStdin \in {"hello_sent", "fallback_sent"} => srcHelloSent)
  /\ (dstStdin \in {"hello_sent", "fallback_sent"} /\ mode = "master_ssh" =>
        mTunnels \in {"open", "closed"})

(* If source failed bootstrap, destination is never spawned. *)
NoDestAfterSourceBootstrapFail ==
  (mPhase = "done_err" /\ srcStdin = "none") => dstState = "none"

(* Master-managed SSH fallback happens only in auto_master mode. *)
FallbackOnlyInAutoMaster ==
  /\ (fallbackUsed => mode = "auto_master")
  /\ (dstStdin = "fallback_sent" => mode = "auto_master" /\ fallbackUsed)

(* Master never reports success unless both daemons connected, reported Success,
   and exited cleanly (post-copy daemon exit errors fail the invocation). *)
NoFalseSuccess ==
  mPhase = "done_ok" =>
    /\ mSrcEnd = "ok"
    /\ mDstEnd = "ok"
    /\ srcState = "exited_ok"
    /\ dstState = "exited_ok"
    /\ srcPeerConn
    /\ dstPeerConn
    /\ destDone

(* Source never reports Success unless peers connected and DestinationDone ran. *)
SourceSuccessRequiresDestDone ==
  srcState \in {"reported_ok", "exited_ok"} => srcPeerConn /\ dstPeerConn /\ destDone

(* Post-connect failures and successes never trigger pre-connect grace abandonment. *)
NoPrematureGraceCutoff ==
  /\ (mSrcEnd \in {"ok", "err_post"} => mDstEnd # "abandoned")
  /\ (mDstEnd \in {"ok", "err_post"} => mSrcEnd # "abandoned")

(* Finished master never leaves tunnels or daemon stdin channels open. *)
NoResourceLeaksOnMasterFinish ==
  mPhase \in {"done_ok", "done_err"} =>
    /\ mTunnels \in {"none", "closed"}
    /\ srcStdin \in {"none", "closed"}
    /\ dstStdin \in {"none", "closed"}
    /\ srcState \in {"none", "exited_ok", "exited_err"}
    /\ dstState \in {"none", "exited_ok", "exited_err"}

-----------------------------------------------------------------------------
\* Liveness property (checked under weak fairness of progress)

EventualTermination == <>Terminated

=============================================================================
