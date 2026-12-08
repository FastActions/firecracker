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

#[cfg(test)]
mod tests {
    use std::num::Wrapping;

    use vhost::vhost_user::message::VhostUserVirtioFeatures;
    use vmm_sys_util::tempfile::TempFile;

    use super::*;
    use crate::devices::virtio::device::VirtioDevice;
    use crate::devices::virtio::generated::virtio_config::VIRTIO_F_VERSION_1;
    use crate::devices::virtio::test_utils::{VirtQueue, default_interrupt};
    use crate::devices::virtio::vhost_user::tests::{FakeBackend, create_mem};
    use crate::vstate::memory::{GuestAddress, GuestMemoryMmap};

    const FEATURES: u64 =
        (1 << VIRTIO_F_VERSION_1) | VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();

    fn guest_memory() -> GuestMemoryMmap {
        let region_size = 0x10000;
        let file = TempFile::new().unwrap().into_file();
        file.set_len(region_size as u64).unwrap();
        create_mem(file, &[(GuestAddress(0), region_size)])
    }

    fn block(backend: &FakeBackend) -> VhostUserBlock {
        VhostUserBlock::new(VhostUserBlockConfig {
            drive_id: "scratch".to_string(),
            partuuid: Some("0eaa91a0-01".to_string()),
            is_root_device: false,
            cache_type: CacheType::Unsafe,
            socket: backend.socket.clone(),
        })
        .unwrap()
    }

    /// Activates `block` on a queue in `mem` on which the guest queued
    /// `served` requests and the backend completed all of them.
    fn activate_and_serve(
        block: &mut VhostUserBlock,
        backend: &FakeBackend,
        mem: &GuestMemoryMmap,
        served: u16,
    ) {
        let queue = VirtQueue::new(GuestAddress(0), mem, QUEUE_SIZE);
        block.queues[0] = queue.create_queue();
        block.activate(mem.clone(), default_interrupt()).unwrap();
        backend.wait_for(|state| (state.ring_starts == 1).then_some(()));

        queue.avail.idx.set(served);
        queue.used.idx.set(served);
        backend.update(|state| state.vring_base = served);
    }

    #[test]
    fn test_prepare_save_stops_ring_at_backend_base() {
        let backend = FakeBackend::new(FEATURES);
        let mem = guest_memory();
        let mut block = block(&backend);

        // Nothing to stop before the guest driver activated the device.
        block.prepare_save();
        assert!(!block.ring_stopped);

        activate_and_serve(&mut block, &backend, &mem, 3);
        block.prepare_save();
        assert!(block.ring_stopped);
        assert_eq!(block.queues[0].next_avail, Wrapping(3));
        assert_eq!(block.queues[0].next_used, Wrapping(3));

        // A ring that is already stopped is not asked for its base again.
        block.prepare_save();
        assert_eq!(backend.wait_for(|state| Some(state.ring_stops)), 1);
    }

    #[test]
    fn test_restart_ring_resumes_from_saved_base() {
        let backend = FakeBackend::new(FEATURES);
        let mem = guest_memory();
        let mut block = block(&backend);
        activate_and_serve(&mut block, &backend, &mem, 3);
        block.prepare_save();

        // Move the guest's avail index off the saved base to tell which of
        // the two the backend is given.
        let queue = VirtQueue::new(GuestAddress(0), &mem, QUEUE_SIZE);
        queue.avail.idx.set(5);
        block.restart_ring().unwrap();
        assert!(!block.ring_stopped);
        backend.wait_for(|state| (state.ring_starts == 2).then_some(()));
        assert_eq!(
            backend.wait_for(|state| Some(state.bases_set.clone())),
            [0, 3]
        );

        // A running ring is left alone. The backend has read everything sent
        // before the base request it answers.
        block.restart_ring().unwrap();
        queue.used.idx.set(5);
        backend.update(|state| state.vring_base = 5);
        block.prepare_save();
        assert_eq!(backend.wait_for(|state| Some(state.ring_starts)), 2);
    }

    #[test]
    fn test_save_restore_activated() {
        let backend = FakeBackend::new(FEATURES);
        let mem = guest_memory();
        let mut block = block(&backend);
        block.set_acked_features(FEATURES);
        activate_and_serve(&mut block, &backend, &mem, 3);
        block.prepare_save();

        let state: VhostUserBlockState =
            bitcode::deserialize(&bitcode::serialize(&block.save()).unwrap()).unwrap();
        let config_space = block.config_space.clone();
        assert!(config_space.contains(&0x69));
        // The VMM that took the snapshot exits before another one restores it.
        drop(block);

        let mut restored =
            VhostUserBlock::restore(BlockConstructorArgs { mem: mem.clone() }, &state).unwrap();
        assert_eq!(restored.id, "scratch");
        assert_eq!(restored.partuuid.as_deref(), Some("0eaa91a0-01"));
        assert_eq!(restored.cache_type, CacheType::Unsafe);
        assert!(!restored.root_device);
        assert_eq!(restored.vu_handle.socket_path, backend.socket);
        assert_eq!(restored.avail_features, FEATURES);
        assert_eq!(restored.acked_features, FEATURES);
        assert_eq!(restored.config_space, config_space);
        assert!(restored.ring_stopped);
        assert_eq!(restored.queues[0].next_avail, Wrapping(3));
        assert!(!restored.is_activated());

        // Activation hands the new connection the saved base, not the avail
        // index the guest has moved on to.
        VirtQueue::new(GuestAddress(0), &mem, QUEUE_SIZE)
            .avail
            .idx
            .set(5);
        restored.activate(mem, default_interrupt()).unwrap();
        assert!(!restored.ring_stopped);
        backend.wait_for(|state| (state.ring_starts == 2).then_some(()));
        assert_eq!(
            backend.wait_for(|state| Some(state.bases_set.clone())),
            [0, 3]
        );
    }

    #[test]
    fn test_save_restore_not_activated() {
        let backend = FakeBackend::new(FEATURES);
        let block = block(&backend);
        let state = block.save();
        drop(block);

        let restored = VhostUserBlock::restore(
            BlockConstructorArgs {
                mem: guest_memory(),
            },
            &state,
        )
        .unwrap();
        assert!(!restored.ring_stopped);
        assert!(!restored.is_activated());
        assert_eq!(restored.avail_features, FEATURES);
    }

    #[test]
    fn test_restore_rejects_backend_without_acked_feature() {
        let backend = FakeBackend::new(FEATURES);
        let mut block = block(&backend);
        block.set_acked_features(1 << VIRTIO_F_VERSION_1);
        let state = block.save();
        drop(block);

        backend.update(|state| state.features &= !(1 << VIRTIO_F_VERSION_1));
        let err = VhostUserBlock::restore(
            BlockConstructorArgs {
                mem: guest_memory(),
            },
            &state,
        )
        .unwrap_err();
        assert!(
            matches!(err, VhostUserBlockError::RestoreFeatures(missing) if missing == 1 << VIRTIO_F_VERSION_1),
            "{err:?}"
        );
    }
}
