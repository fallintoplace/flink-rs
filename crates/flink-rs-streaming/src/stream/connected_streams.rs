// SPDX-License-Identifier: MIT OR Apache-2.0
//! Build keyed operators that consume two typed stream inputs.

use super::*;

/// Two streams that keep their input types while sharing a downstream operator.
pub struct ConnectedStreams<T1, T2> {
    first: DataStream<T1>,
    second: DataStream<T2>,
}

impl<T1, T2> ConnectedStreams<T1, T2>
where
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    pub(super) fn new(first: DataStream<T1>, second: DataStream<T2>) -> Self {
        Self { first, second }
    }

    /// Selects a common key independently from each input stream.
    ///
    /// Equal keys from either input share the same state and timer scope.
    pub fn key_by<K, F1, F2>(
        self,
        first_selector: F1,
        second_selector: F2,
    ) -> KeyedConnectedStreams<K, T1, T2>
    where
        K: Send + Sync + 'static,
        F1: Fn(&T1) -> K + Send + Sync + 'static,
        F2: Fn(&T2) -> K + Send + Sync + 'static,
    {
        KeyedConnectedStreams {
            first: self.first.key_by(first_selector),
            second: self.second.key_by(second_selector),
        }
    }

    /// Selects a common key with fallible selectors for the two input streams.
    ///
    /// A selector error stops execution and reports which input record failed.
    pub fn try_key_by<K, F1, F2, E1, E2>(
        self,
        first_selector: F1,
        second_selector: F2,
    ) -> KeyedConnectedStreams<K, T1, T2>
    where
        K: Send + Sync + 'static,
        F1: Fn(&T1) -> Result<K, E1> + Send + Sync + 'static,
        F2: Fn(&T2) -> Result<K, E2> + Send + Sync + 'static,
        E1: fmt::Display,
        E2: fmt::Display,
    {
        KeyedConnectedStreams {
            first: self.first.try_key_by(first_selector),
            second: self.second.try_key_by(second_selector),
        }
    }
}

/// Connected streams keyed independently with selectors that return the same key type.
pub struct KeyedConnectedStreams<K, T1, T2> {
    first: KeyedStream<K, T1>,
    second: KeyedStream<K, T2>,
}

impl<K, T1, T2> KeyedConnectedStreams<K, T1, T2>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    /// Processes both inputs with shared per-key state, timers, and side outputs.
    ///
    /// The factory creates a fresh function and in-memory state store for each
    /// local execution. Records from the two inputs are handled as the local
    /// runtime receives them; event-time progress follows the minimum active
    /// input watermark.
    pub fn process<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: KeyedCoProcessFunction<K, T1, T2, U>,
    {
        let first_stream = &self.first.stream;
        let second_stream = &self.second.stream;
        let processing_time = Arc::clone(&first_stream.environment.processing_time);
        let factory = Arc::new(factory);
        let process: IncrementalFactoryFn = Arc::new(move || {
            Box::new(KeyedCoProcessOperator::<K, T1, T2, U, Function>::new(
                factory(),
                Arc::clone(&processing_time),
            ))
        });
        let node_id = first_stream
            .environment
            .lock_graph()
            .add_keyed_co_process::<KeyedValue<K, T1>, KeyedValue<K, T2>, U>(
                first_stream.node_id,
                second_stream.node_id,
                type_name::<KeyedValue<K, T1>>(),
                type_name::<KeyedValue<K, T2>>(),
                process,
            );
        first_stream.stream_for_node(node_id)
    }
}
