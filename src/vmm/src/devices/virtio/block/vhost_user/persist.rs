// Copyright 2023 Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//! Defines the structures needed for saving/restoring block devices.

use serde::{Deserialize, Serialize};

use super::device::{VhostUserBlock, VhostUserBlockConfig};
use super::{NUM_QUEUES, QUEUE_SIZE, VhostUserBlockError};
use crate::devices::virtio::block::CacheType;
use crate::devices::virtio::block::persist::BlockConstructorArgs;
use crate::devices::virtio::device::VirtioDeviceType;
use crate::devices::virtio::persist::VirtioDeviceState;
use crate::snapshot::Persist;
use crate::utils::u64_to_usize;

/// vhost-user block device state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VhostUserBlockState {
    id: String,
    partuuid: Option<String>,
    cache_type: CacheType,
    root_device: bool,
    socket_path: String,
    vu_acked_protocol_features: u64,
    config_space: Vec<u8>,
    pub virtio_state: VirtioDeviceState,
}

impl Persist<'_> for VhostUserBlock {
    type State = VhostUserBlockState;
    type ConstructorArgs = BlockConstructorArgs;
    type Error = VhostUserBlockError;

    fn save(&self) -> Self::State {
        VhostUserBlockState {
            id: self.id.clone(),
            partuuid: self.partuuid.clone(),
            cache_type: self.cache_type,
            root_device: self.root_device,
            socket_path: self.vu_handle.socket_path.clone(),
            vu_acked_protocol_features: self.vu_acked_protocol_features,
            config_space: self.config_space.clone(),
            virtio_state: VirtioDeviceState::from_device(self),
        }
    }

    fn restore(
        constructor_args: Self::ConstructorArgs,
        state: &Self::State,
    ) -> Result<Self, Self::Error> {
        let mut device = VhostUserBlock::new(VhostUserBlockConfig {
            drive_id: state.id.clone(),
            partuuid: state.partuuid.clone(),
            is_root_device: state.root_device,
            cache_type: state.cache_type,
            socket: state.socket_path.clone(),
        })?;
        // The guest negotiated against the saved backend; the backend this
        // connects to must offer at least what was acked then.
        let missing = state.virtio_state.acked_features & !device.avail_features;
        if missing != 0 {
            return Err(VhostUserBlockError::RestoreFeatures(missing));
        }
        device.queues = state
            .virtio_state
            .build_queues_checked(
                &constructor_args.mem,
                VirtioDeviceType::Block,
                u64_to_usize(NUM_QUEUES),
                QUEUE_SIZE,
            )
            .map_err(VhostUserBlockError::Persist)?;
        device.avail_features = state.virtio_state.avail_features;
        device.acked_features = state.virtio_state.acked_features;
        device.config_space = state.config_space.clone();
        device.ring_stopped = state.virtio_state.activated;
        Ok(device)
    }
}
