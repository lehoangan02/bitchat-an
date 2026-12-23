//! One BLE link, in either role.
//!
//! `Central` scans for and connects to a device advertising BitChat.
//! `Host` (macOS and Linux, `--host`) advertises the service and waits for others to connect.
//! The methods mirror the subset of btleplug's `Peripheral` that the app uses.

use std::collections::BTreeSet;
use std::pin::Pin;

use btleplug::api::{Characteristic, Peripheral as _, ValueNotification, WriteType};
use btleplug::platform::Peripheral;
use futures::{Stream, StreamExt};

type Notifications = Pin<Box<dyn Stream<Item = ValueNotification> + Send>>;

pub enum Link {
    Central(Peripheral),
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    Host(host::Host),
}

impl Link {
    pub async fn discover_services(&self) -> btleplug::Result<()> {
        match self {
            Link::Central(p) => p.discover_services().await,
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Link::Host(_) => Ok(()),
        }
    }

    pub fn characteristics(&self) -> BTreeSet<Characteristic> {
        match self {
            Link::Central(p) => p.characteristics(),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Link::Host(_) => BTreeSet::from([host::characteristic()]),
        }
    }

    pub async fn subscribe(&self, characteristic: &Characteristic) -> btleplug::Result<()> {
        match self {
            Link::Central(p) => p.subscribe(characteristic).await,
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Link::Host(_) => Ok(()),
        }
    }

    pub async fn notifications(&self) -> btleplug::Result<Notifications> {
        match self {
            Link::Central(p) => Ok(reassemble(p.notifications().await?)),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Link::Host(h) => Ok(reassemble(h.notifications().await?)),
        }
    }

    pub async fn write(
        &self,
        characteristic: &Characteristic,
        data: &[u8],
        write_type: WriteType,
    ) -> btleplug::Result<()> {
        // Anything bigger than one BLE packet is split here and rebuilt by `reassemble`.
        let frames = split(data);
        let split_up = frames.len() > 1;
        for frame in &frames {
            match self {
                Link::Central(p) => {
                    // Acknowledged writes, so that no piece of a long message is dropped.
                    let write_type = if split_up { WriteType::WithResponse } else { write_type };
                    p.write(characteristic, frame, write_type).await?
                }
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                Link::Host(h) => {
                    h.send(frame).await?;
                    if split_up {
                        // Notifications are not acknowledged; do not overrun the queue.
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                }
            }
        }
        Ok(())
    }

    /// False once the host is gone. A `Host` just keeps advertising.
    ///
    /// The radio link can outlive the program on the other end, so instead of asking the
    /// adapter this sends an empty frame and requires it to be acknowledged.
    pub async fn is_alive(&self, characteristic: &Characteristic) -> bool {
        match self {
            Link::Central(p) => {
                let ping = p.write(characteristic, &[MARKER, 0], WriteType::WithResponse);
                matches!(tokio::time::timeout(std::time::Duration::from_secs(3), ping).await, Ok(Ok(())))
            }
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Link::Host(_) => true,
        }
    }

    pub async fn disconnect(&self) {
        if let Link::Central(p) = self {
            let _ = p.disconnect().await;
        }
    }
}

/// Frame: marker, flags, data. Packets start with their version byte (1), never with the marker.
const MARKER: u8 = 0xFB;
const FIRST: u8 = 1;
const LAST: u8 = 2;
const CHUNK: usize = 180;

fn split(data: &[u8]) -> Vec<Vec<u8>> {
    if data.len() <= CHUNK {
        return vec![data.to_vec()];
    }
    let count = data.chunks(CHUNK).count();
    data.chunks(CHUNK)
        .enumerate()
        .map(|(i, chunk)| {
            let flags = if i == 0 { FIRST } else { 0 } | if i + 1 == count { LAST } else { 0 };
            [&[MARKER, flags][..], chunk].concat()
        })
        .collect()
}

/// Returns the whole packet once all of its frames have arrived.
fn join(buffer: &mut Vec<u8>, frame: Vec<u8>) -> Option<Vec<u8>> {
    if frame.first() != Some(&MARKER) || frame.len() < 2 {
        return Some(frame);
    }
    if frame[1] & FIRST != 0 {
        buffer.clear();
    }
    buffer.extend_from_slice(&frame[2..]);
    (frame[1] & LAST != 0).then(|| std::mem::take(buffer))
}

fn reassemble(frames: Notifications) -> Notifications {
    let mut buffer = Vec::new();
    Box::pin(frames.filter_map(move |mut notification| {
        let whole = join(&mut buffer, std::mem::take(&mut notification.value)).map(|value| {
            notification.value = value;
            notification
        });
        futures::future::ready(whole)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_packets_survive_splitting() {
        for len in [1, 180, 181, 360, 2000] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8 + 1).filter(|b| *b != MARKER).collect();
            let mut buffer = Vec::new();
            let out: Vec<_> = split(&data).into_iter().filter_map(|f| join(&mut buffer, f)).collect();
            assert_eq!(out, vec![data]);
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub mod host {
    use std::time::Duration;

    use ble_peripheral_rust::gatt::{
        characteristic::Characteristic as GattCharacteristic,
        peripheral_event::{PeripheralEvent, RequestResponse, WriteRequestResponse},
        properties::{AttributePermission, CharacteristicProperty},
        service::Service,
    };
    use ble_peripheral_rust::{Peripheral as Advertiser, PeripheralImpl};
    use btleplug::api::{CharPropFlags, Characteristic, ValueNotification};
    use tokio::sync::{mpsc, Mutex};

    use super::Notifications;
    use crate::data_structures::{BITCHAT_CHARACTERISTIC_UUID, BITCHAT_SERVICE_UUID};

    /// Sent on the UI channel when another device subscribes after the first one.
    pub const PEER_SUBSCRIBED: &str = "__PEER_SUBSCRIBED__";

    pub struct Host {
        advertiser: Mutex<Advertiser>,
        incoming: Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
    }

    pub fn characteristic() -> Characteristic {
        Characteristic {
            uuid: BITCHAT_CHARACTERISTIC_UUID,
            service_uuid: BITCHAT_SERVICE_UUID,
            properties: CharPropFlags::WRITE
                | CharPropFlags::WRITE_WITHOUT_RESPONSE
                | CharPropFlags::NOTIFY,
            descriptors: Default::default(),
        }
    }

    fn other<E: std::fmt::Display>(e: E) -> btleplug::Error {
        btleplug::Error::Other(e.to_string().into())
    }

    impl Host {
        /// Advertise the BitChat service and return once a device has subscribed.
        pub async fn start(ui_tx: mpsc::Sender<String>) -> btleplug::Result<Host> {
            let (event_tx, mut events) = mpsc::channel::<PeripheralEvent>(256);
            let mut advertiser = Advertiser::new(event_tx).await.map_err(other)?;

            let mut waited = 0;
            while !advertiser.is_powered().await.map_err(other)? {
                if waited >= 100 {
                    return Err(other("Bluetooth is off or not permitted"));
                }
                waited += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            advertiser
                .add_service(&Service {
                    uuid: BITCHAT_SERVICE_UUID,
                    primary: true,
                    characteristics: vec![GattCharacteristic {
                        uuid: BITCHAT_CHARACTERISTIC_UUID,
                        properties: vec![
                            CharacteristicProperty::Write,
                            CharacteristicProperty::WriteWithoutResponse,
                            CharacteristicProperty::Notify,
                        ],
                        permissions: vec![AttributePermission::Writeable],
                        value: None,
                        descriptors: Vec::new(),
                    }],
                })
                .await
                .map_err(other)?;
            advertiser
                .start_advertising("bitchat", &[BITCHAT_SERVICE_UUID])
                .await
                .map_err(other)?;

            let (data_tx, data_rx) = mpsc::unbounded_channel();
            let (first_tx, mut first_rx) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                let mut had_subscriber = false;
                while let Some(event) = events.recv().await {
                    match event {
                        PeripheralEvent::WriteRequest { value, responder, .. } => {
                            let _ = data_tx.send(value);
                            let _ = responder.send(WriteRequestResponse {
                                response: RequestResponse::Success,
                            });
                        }
                        PeripheralEvent::CharacteristicSubscriptionUpdate { subscribed: true, .. } => {
                            // Give the other side time to start listening before we send.
                            let ui_tx = ui_tx.clone();
                            let first_tx = first_tx.clone();
                            let is_first = !had_subscriber;
                            had_subscriber = true;
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                if is_first {
                                    let _ = first_tx.send(());
                                } else {
                                    let _ = ui_tx.send(PEER_SUBSCRIBED.to_string()).await;
                                }
                            });
                        }
                        _ => {}
                    }
                }
            });

            first_rx.recv().await.ok_or_else(|| other("advertising stopped"))?;

            Ok(Host {
                advertiser: Mutex::new(advertiser),
                incoming: Mutex::new(Some(data_rx)),
            })
        }

        /// Writes received from connected devices. Can only be taken once.
        pub(super) async fn notifications(&self) -> btleplug::Result<Notifications> {
            let receiver = self
                .incoming
                .lock()
                .await
                .take()
                .ok_or_else(|| other("notifications already taken"))?;
            Ok(Box::pin(futures::stream::unfold(receiver, |mut rx| async move {
                let value = rx.recv().await?;
                Some((
                    ValueNotification { uuid: BITCHAT_CHARACTERISTIC_UUID, value },
                    rx,
                ))
            })))
        }

        /// Notify every subscribed device.
        pub(super) async fn send(&self, data: &[u8]) -> btleplug::Result<()> {
            self.advertiser
                .lock()
                .await
                .update_characteristic(BITCHAT_CHARACTERISTIC_UUID, data.to_vec())
                .await
                .map_err(other)
        }
    }
}
