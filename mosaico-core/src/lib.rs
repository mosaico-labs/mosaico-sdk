mod client;
mod comm;
mod error;
mod listing;
mod locator;
mod metadata;
mod ontology;
mod query;
mod read;
mod scope;
mod time;
mod write;

pub use client::{MosaicoClient, Notification};
pub use comm::connection::{Compression, ConnectOptions, SemVerItem, ServerConfig, ServerInfo};
pub use error::{Error, ErrorKind, Result};
pub use listing::{PageStart, SequenceCursor, SequenceNames, SequenceOrder, SequencePage};
pub use locator::{check_sequence_name, topic_name};
pub use metadata::UserMetadata;
pub use ontology::{Encode, Format, Message, Ontology, RecordBuilder};
pub use query::{
    Aggregator, ClusterOptions, Condition, IntersectOptions, Operator, Query, QueryExpression,
    QueryOntologyCatalog, QueryPart, QueryResponse, QueryResponseItem, QueryResponseItemTopic,
    QuerySequence, QueryTopic, QueryableField, TopicCluster, Value, clusterize_topics,
    intersect_topics,
};
pub use read::data_streamer::TopicDataStreamer;
pub use read::merge_reader::{MergeWindow, WindowBatch};
pub use read::sequence::{SequenceHandler, SessionInfo};
pub use read::sequence_streamer::{RowRef, SequenceDataStreamer, SequenceWindowStreamer};
pub use read::streamer::{CloseHandle, TopicBatchStreamer};
pub use read::topic::TopicHandler;
pub use time::{Timestamp, TimestampRange};
#[doc(hidden)]
pub use write::batch_writer::estimate;
#[doc(hidden)]
pub use write::rows::encode_rows;
pub use write::rows::record_schema;
pub use write::sequence::SequenceWriter;
pub use write::session::{Interrupter, SessionLevelErrorPolicy};
pub use write::topic::{FlushPolicy, TopicLevelErrorPolicy, TopicWriter, TopicWriterStatus};
#[doc(hidden)]
pub use write::values::RowValue;
