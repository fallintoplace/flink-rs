// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep source creation and graph registration separate from environment execution.

use super::*;

impl ExecutionEnvironment {
    /// Creates a bounded source that reads UTF-8 lines from a file.
    ///
    /// The file is opened for each execution, and records are read lazily as
    /// the runtime polls the source. Line delimiters may be LF, CRLF, or CR;
    /// the delimiter is removed, and a final line without a delimiter is
    /// emitted. Each record has no event-time timestamp. Invalid UTF-8 and
    /// filesystem errors fail the source with the affected path.
    pub fn from_text_file(&self, path: impl Into<std::path::PathBuf>) -> DataStream<String> {
        self.from_text_files([path])
    }

    /// Creates a bounded source that reads UTF-8 lines from files and directories.
    ///
    /// Directories are read recursively. File paths are sorted for stable local
    /// execution, duplicate files are read once, and nested entries whose names
    /// start with `.` or `_` are skipped. Symlinks are skipped. The source
    /// discovers paths and opens the first file for each execution, then reads
    /// one line at a time as the runtime polls it. Records have no event-time
    /// timestamp. Invalid UTF-8 and filesystem errors fail the source with the
    /// affected path.
    pub fn from_text_files<I, P>(&self, paths: I) -> DataStream<String>
    where
        I: IntoIterator<Item = P>,
        P: Into<std::path::PathBuf>,
    {
        let paths = Arc::new(paths.into_iter().map(Into::into).collect::<Vec<_>>());
        self.from_polling_source(move || text_file_source::TextFileSource::new(Arc::clone(&paths)))
    }

    /// Creates a bounded source from an owned collection.
    ///
    /// Values are retained by the source and can be processed again when the
    /// same environment is executed a second time. The collection itself does
    /// not require `T: Clone`.
    pub fn from_collection<T, I>(&self, values: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = T>,
    {
        let records = values
            .into_iter()
            .map(|value| RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), None)))
            .collect::<Vec<_>>();
        self.add_collection_source(records)
    }

    /// Creates a bounded source from records with optional event-time timestamps.
    pub fn from_records<T, I>(&self, records: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamRecord<T>>,
    {
        let records = records
            .into_iter()
            .map(|record| {
                let timestamp = record.timestamp();
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(record.into_value()), timestamp))
            })
            .collect::<Vec<_>>();
        self.add_collection_source(records)
    }

    /// Creates a bounded source from a factory that returns a fresh record iterator per execution.
    ///
    /// Records are created as the local executor requests them instead of being
    /// collected into a source buffer. The source emits a final `MAX` watermark
    /// when its iterator is exhausted.
    pub fn from_record_source<T, I, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamRecord<T>> + Send + 'static,
        I::IntoIter: Send + 'static,
        F: Fn() -> I + Send + Sync + 'static,
    {
        let source: IteratorSourceFn = Arc::new(move || {
            Box::new(source_factory().into_iter().map(|record| {
                let timestamp = record.timestamp();
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(record.into_value()), timestamp))
            }))
        });
        self.add_iterator_source(source)
    }

    /// Creates a bounded source from records and explicit control events.
    ///
    /// A final `MAX` watermark is emitted when the bounded source completes.
    /// An idle source is reactivated first, matching Flink's bounded source
    /// completion behavior. Watermarks emitted while the source is idle are
    /// ignored, and repeated status changes are deduplicated.
    /// Emitting a record resumes an idle source before later watermarks.
    pub fn from_elements<T, I>(&self, elements: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamElement<T>>,
    {
        let events = elements
            .into_iter()
            .map(runtime_event_from_element)
            .collect::<Vec<_>>();
        self.add_collection_source(events)
    }

    /// Creates a bounded rich source from a factory.
    ///
    /// The factory runs for every execution. The runtime calls `open`, then
    /// `run`, then `close` once per source instance. Source events pass through
    /// the same bounded-source watermark completion rules as `from_elements`.
    /// Events are buffered in memory by the local executor.
    pub fn from_rich_bounded_source<T, S, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        S: RichSourceFunction<T>,
        F: Fn() -> S + Send + Sync + 'static,
    {
        let source: RichSourceFn = Arc::new(move || {
            Box::new(TypedRichBoundedSource {
                source: source_factory(),
                value_type: PhantomData,
            })
        });
        self.add_rich_bounded_source(source)
    }

    /// Creates a polling source that can wait between stream elements.
    ///
    /// When the source returns `Pending`, window processing-time timers advance
    /// during the requested wait. When it returns `Finished`, the runtime
    /// reactivates an idle source and emits the final `MAX` watermark. Each
    /// execution creates a new source with `source_factory`; the runtime calls
    /// its `open` hook before polling and its `close` hook after completion or
    /// failure. A record or watermark emitted after an idle status also
    /// reactivates the source before forwarding that event.
    ///
    /// Polling execution supports one or more polling sources, bounded sources,
    /// unions, single-input transforms, and one or more sinks. Paths can include
    /// `map`, `flat_map`, `filter`, `key_by`, keyed reductions, event-time and
    /// processing-time window reductions, and tagged side outputs.
    pub fn from_polling_source<T, S, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        S: PollingSource<T>,
        F: Fn() -> S + Send + Sync + 'static,
    {
        let source: PollingSourceFn = Arc::new(move || {
            Box::new(TypedPollingSource {
                source: source_factory(),
                value_type: PhantomData,
            })
        });
        self.add_polling_source(source)
    }

    /// Creates a bounded source with explicit physical input subpartitions.
    ///
    /// Each element is paired with the subpartition index that produced it.
    /// The runtime combines their watermarks before downstream operators
    /// receive them. The configured indexes describe one shared input channel;
    /// watermark status events are not supported when it has multiple
    /// subpartitions. Each subpartition receives a final `MAX` watermark when
    /// the source completes.
    pub fn from_subpartitioned_elements<T, I>(
        &self,
        input_subpartitions: Vec<usize>,
        elements: I,
    ) -> Result<DataStream<T>, StreamBuildError>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = (usize, StreamElement<T>)>,
    {
        StatusWatermarkValve::with_subpartitions(vec![input_subpartitions.clone()])
            .map_err(StreamBuildError::WatermarkValve)?;
        let configured_subpartitions = input_subpartitions.iter().copied().collect::<HashSet<_>>();
        let mut source_elements = Vec::new();

        for (subpartition_index, element) in elements {
            if !configured_subpartitions.contains(&subpartition_index) {
                return Err(StreamBuildError::WatermarkValve(
                    WatermarkValveError::InvalidSubpartitionIndex {
                        channel_index: 0,
                        subpartition_index,
                    },
                ));
            }

            let event = match element {
                StreamElement::Record(record) => {
                    let timestamp = record.timestamp();
                    RuntimeEvent::Record(RuntimeRecord::new(
                        Arc::new(record.into_value()),
                        timestamp,
                    ))
                }
                StreamElement::LatencyMarker(marker) => RuntimeEvent::LatencyMarker(marker),
                StreamElement::RecordAttributes(attributes) => {
                    RuntimeEvent::RecordAttributes(attributes)
                }
                StreamElement::Watermark(watermark) => RuntimeEvent::Watermark(watermark),
                StreamElement::WatermarkStatus(status) => RuntimeEvent::WatermarkStatus(status),
            };
            source_elements.push((subpartition_index, event));
        }

        let source_elements = Arc::new(source_elements);
        let input_subpartitions = Arc::new(input_subpartitions);
        let source: SourceFn = Arc::new(move || {
            finish_subpartitioned_source(&input_subpartitions, &source_elements)
                .map_err(|error| error.to_string())
        });
        Ok(self.add_source(source))
    }

    pub(super) fn add_collection_source<T>(&self, events: Vec<RuntimeEvent>) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        self.add_prepared_source(finish_bounded_source(events))
    }

    pub(super) fn add_iterator_source<T>(&self, source: IteratorSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_iterator_source::<T>("IteratorSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    pub(super) fn add_prepared_source<T>(&self, events: Vec<RuntimeEvent>) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let events = Arc::new(events);
        let source_events = Arc::clone(&events);
        let source: SourceFn = Arc::new(move || Ok(source_events.as_ref().clone()));
        self.add_source(source)
    }

    pub(super) fn add_polling_source<T>(&self, source: PollingSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_polling_source::<T>("PollingSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    pub(super) fn add_rich_bounded_source<T>(&self, source: RichSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_rich_bounded_source::<T>("RichBoundedSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    pub(super) fn add_source<T>(&self, source: SourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_source::<T>("CollectionSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }
}
