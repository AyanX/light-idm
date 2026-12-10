use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct Cancellation(watch::Sender<bool>);

impl Default for Cancellation {
    fn default() -> Self {
        Self(watch::channel(false).0)
    }
}

impl Cancellation {
    pub(crate) fn cancel(&self) {
        self.0.send_replace(true);
    }

    pub(crate) async fn wait(&self) {
        let mut receiver = self.0.subscribe();
        let _ = receiver.wait_for(|cancelled| *cancelled).await;
    }

    #[cfg(feature = "peer-transfer")]
    pub(crate) fn borrow(&self) -> watch::Ref<'_, bool> {
        self.0.borrow()
    }

    #[cfg(feature = "peer-transfer")]
    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.0.subscribe()
    }
}
