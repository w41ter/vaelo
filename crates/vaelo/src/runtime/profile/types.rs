// SPDX-License-Identifier: Apache-2.0

//! Public profiling data types shared by the enabled and no-op builds.

use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub enum ProfileStage {
    ClientPayloadEncode = 0,
    ClientCallContextAlloc = 1,
    ClientFrameEncode = 2,
    ClientSubmitWrite = 3,
    ClientFrameDecode = 4,
    ClientCompleteContext = 5,
    ClientResponseDecode = 6,
    ClientRpcLatency = 7,
    ServerFrameDecode = 8,
    ServerServiceDispatch = 9,
    ServerServiceFinish = 10,
    ServerFrameEncode = 11,
    ServerSubmitWrite = 12,
    TransportWriteRequestAlloc = 13,
    TransportSubmitQueue = 14,
    TransportCurrentSocket = 15,
    TransportBuildBatch = 16,
    TransportBuildIoSlices = 17,
    TransportSyscallWrite = 18,
    TransportConsumeWritten = 19,
    TransportFinishRequest = 20,
    TransportPendingAdd = 21,
}

#[derive(Clone, Copy, Debug)]
pub enum ProfileEvent {
    TransportSubmitBecameWriter = 0,
    TransportSubmitQueued = 1,
    TransportWriteAttemptBytes = 2,
    TransportWriteIovCount = 3,
    TransportWriteOkBytes = 4,
    TransportWriteOk = 5,
    TransportWriteWouldBlock = 6,
    TransportWriteZero = 7,
    TransportWriteError = 8,
    H2PublishInlineOwner = 9,
    H2PublishOwnerBusy = 10,
    H2DriveReadyStreams = 11,
    H2WriteAttemptBytes = 12,
    H2WriteIovCount = 13,
    H2WriteOkBytes = 14,
    H2WriteOk = 15,
    H2WriteWouldBlock = 16,
    H2ReadOkBytes = 17,
    H2ReadFrames = 18,
    H2ClientDriveReadyStreams = 19,
    H2ServerDriveReadyStreams = 20,
    H2ClientWriteOk = 21,
    H2ServerWriteOk = 22,
    H2ReadyDuplicateSuppressed = 23,
    H2ReadyDrainNoOutput = 24,
    H2DataEncodedBytes = 25,
    H2HeadersEncodedBytes = 26,
    H2ControlEncodedBytes = 27,
    H2WindowUpdateEncodedBytes = 28,
    H2AppWriteBytes = 29,
    H2ControlWriteBytes = 30,
    H2AppOnlyWrite = 31,
    H2ControlOnlyWrite = 32,
    H2MixedWrite = 33,
    H2FlowBlocked = 34,
    H2FlowResumed = 35,
    H2HpackCacheHit = 36,
    H2HpackDeferred = 37,
    H2HpackTableCopy = 38,
    H2HpackBudgetFallback = 39,
}

#[derive(Clone, Debug)]
pub struct ProfileStageSnapshot {
    pub name: &'static str,
    pub samples: u64,
    pub total: Duration,
    pub average: Duration,
    pub max: Duration,
}

#[derive(Clone, Debug)]
pub struct ProfileEventSnapshot {
    pub name: &'static str,
    pub samples: u64,
    pub total: u64,
    pub average: u64,
    pub max: u64,
}
