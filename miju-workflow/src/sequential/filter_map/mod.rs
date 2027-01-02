//! Split an iterable into element tasks and collect the retained outputs.
//!
//! Each element runs the same handler, which returns `Some(output)` to retain a
//! value or `None` to discard it. A collector waits through
//! [`WaitForCompletion`] and forwards a nonempty `Vec<Output>` to the next step.
//! Collection order follows the backend's result stream; input order is not
//! guaranteed. See [`SteppedFlow::filter_map`] for empty-result behavior.

use std::{fmt::Display, marker::PhantomData, str::FromStr};

use futures_util::{FutureExt, Sink, SinkExt, StreamExt, future::BoxFuture};
use miju_core::{
    backend::{
        Backend, BackendConfig, TaskSinkError, WaitForCompletion, WireFormatBackend, codec::Codec,
    },
    error::BoxDynError,
    task::task_fn::{TaskFn, task_fn},
    task::{
        Task,
        builder::TaskBuilder,
        metadata::{Metadata, MetadataError, MetadataStore},
        task_id::{GenerateId, TaskId},
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{from_value, to_value};
use tower::Service;

use crate::{
    SteppedService,
    sequential::{
        context::{StepContext, WorkflowContext},
        router::{GoTo, StepResponse, WorkflowRouter},
        service::handle_step_result,
        step::{Layer, Stack, Step},
        workflow::SteppedFlow,
    },
    task_id_metadata::{StoredTaskId, is_tagged},
};

/// A layer that filters and maps task inputs to outputs.
#[derive(Debug)]
pub struct FilterMap<F, I> {
    filter_map: F,
    _marker: PhantomData<I>,
}

impl<F: Clone, I> Clone for FilterMap<F, I> {
    fn clone(&self) -> Self {
        Self {
            filter_map: self.filter_map.clone(),
            _marker: PhantomData,
        }
    }
}

impl<F, I> FilterMap<F, I> {
    /// Creates a new `FilterMap` layer with the given filter and map function.
    pub fn new(filter_map: F) -> Self {
        Self {
            filter_map,
            _marker: PhantomData,
        }
    }
}

/// The filter map step that applies filtering and mapping to task inputs.
#[derive(Debug)]
pub struct FilterMapStep<F, S, I> {
    filter_map: F,
    step: S,
    _marker: PhantomData<I>,
}

impl<F: Clone, S: Clone, I> Clone for FilterMapStep<F, S, I> {
    fn clone(&self) -> Self {
        Self {
            filter_map: self.filter_map.clone(),
            step: self.step.clone(),
            _marker: PhantomData,
        }
    }
}

impl<S, F, I> Layer<S> for FilterMap<F, I>
where
    F: Clone,
{
    type Step = FilterMapStep<F, S, I>;

    fn layer(&self, step: S) -> Self::Step {
        FilterMapStep {
            filter_map: self.filter_map.clone(),
            step,
            _marker: PhantomData,
        }
    }
}

/// The filter service that handles filtering and mapping of task inputs to outputs.
#[derive(Debug)]
pub struct FilterService<F, Backend, Input, Iter> {
    service: F,
    _marker: PhantomData<(Backend, Input, Iter)>,
}

impl<F: Clone, Backend, Input, Iter> Clone for FilterService<F, Backend, Input, Iter> {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            _marker: PhantomData,
        }
    }
}

/// The state of the filter operation
#[derive(Debug, Clone, Deserialize, Serialize)]
#[non_exhaustive]
pub enum FilterState {
    /// Initializing state
    Init,
    /// Process one element through the filter handler
    SingleStep,
    /// Collector state to gather results
    Collector,
}

const FILTER_STATE_KEY: &str = "miju_workflow.filter.state";

impl std::fmt::Display for FilterState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Init => write!(f, "Init"),
            Self::SingleStep => write!(f, "SingleStep"),
            Self::Collector => write!(f, "Collector"),
        }
    }
}

/// Represents an invalid FilterState
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FilterStateParseError {
    /// Invalid filter state
    #[error("invalid filter state: {0}")]
    InvalidState(String),
}

impl std::str::FromStr for FilterState {
    type Err = FilterStateParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Init" => Ok(Self::Init),
            "SingleStep" => Ok(Self::SingleStep),
            "Collector" => Ok(Self::Collector),
            _ => Err(FilterStateParseError::InvalidState(s.to_owned())),
        }
    }
}

/// Represents an invalid [`FilterState`]
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FilterStateError {
    /// The filter state is missing
    #[error("the data for key {FILTER_STATE_KEY} is missing")]
    MissingKey,

    /// Could not parse the filter state
    #[error(transparent)]
    Parse(#[from] FilterStateParseError),

    /// Duplicate entry
    #[error("Duplicate entry: {0}")]
    DuplicateEntry(#[from] MetadataError),
}

impl Metadata for FilterState {
    type Error = FilterStateError;

    fn extract(map: &MetadataStore) -> Result<Self, Self::Error> {
        let value = map
            .get(FILTER_STATE_KEY)
            .ok_or(FilterStateError::MissingKey)?;

        Ok(value.parse::<Self>()?)
    }

    fn inject(&self, map: &mut MetadataStore) -> Result<(), FilterStateError> {
        map.insert(FILTER_STATE_KEY, self.to_string())?;
        Ok(())
    }
}

/// Metadata listing the element task IDs awaited by a collector.
///
/// The initializer writes this context when it enqueues the collector.
/// ID lists use tagged JSON with `miju_workflow.filter.task_id_encoding = 1`.
/// Marker-free legacy lists retain comma splitting and displayed-ID parsing.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterContext {
    task_ids: Vec<TaskId>,
}

const FILTER_CONTEXT_TASK_IDS_KEY: &str = "miju_workflow.filter.task_ids";
const FILTER_CONTEXT_ID_ENCODING_KEY: &str = "miju_workflow.filter.task_id_encoding";

/// Error representing an invalid [`FilterContext`] state
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FilterContextError {
    /// The collector task ID list is missing
    #[error("the entry for key {FILTER_CONTEXT_TASK_IDS_KEY} is missing")]
    MissingKey,

    /// Could not parse the provided task_id
    #[error("could not parse task id")]
    ParseTaskId,

    /// Duplicate entry
    #[error("Duplicate entry: {0}")]
    DuplicateEntry(#[from] MetadataError),
}

impl Metadata for FilterContext {
    type Error = FilterContextError;

    fn extract(map: &MetadataStore) -> Result<Self, Self::Error> {
        let tagged = is_tagged(map.get(FILTER_CONTEXT_ID_ENCODING_KEY))
            .map_err(|_| FilterContextError::ParseTaskId)?;
        let value = map
            .get(FILTER_CONTEXT_TASK_IDS_KEY)
            .ok_or(FilterContextError::MissingKey)?;

        let task_ids = if tagged {
            serde_json::from_str::<Vec<StoredTaskId>>(value)
                .map_err(|_| FilterContextError::ParseTaskId)?
                .into_iter()
                .map(StoredTaskId::into_task_id)
                .collect::<Result<_, _>>()
                .map_err(|_| FilterContextError::ParseTaskId)?
        } else if value.is_empty() {
            Vec::new()
        } else {
            value
                .split(',')
                .map(|id| {
                    id.parse::<TaskId>()
                        .map_err(|_| FilterContextError::ParseTaskId)
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        Ok(Self { task_ids })
    }

    fn inject(&self, map: &mut MetadataStore) -> Result<(), FilterContextError> {
        let value = self
            .task_ids
            .iter()
            .map(StoredTaskId::from)
            .collect::<Vec<_>>();

        map.insert(
            FILTER_CONTEXT_TASK_IDS_KEY,
            serde_json::to_string(&value).map_err(|_| FilterContextError::ParseTaskId)?,
        )?;
        map.insert(FILTER_CONTEXT_ID_ENCODING_KEY, "1")?;

        Ok(())
    }
}

impl<F, B, Input, CodecError, Err, Output, Iter, Compact> Service<Task<Compact>>
    for FilterService<F, B, Input, Iter>
where
    F: Service<Task<Input>, Response = Option<Output>>,
    B: Backend<Error = Err>
        + WireFormatBackend<Compact = Compact>
        + BackendConfig
        + Send
        + Sync
        + 'static
        + Clone
        + Sink<Task<B::Compact>, Error = Err>
        + WaitForCompletion<GoTo<StepResponse>>
        + Unpin,
    B::Codec: Codec<Vec<Input>, Error = CodecError, Compact = B::Compact>
        + Codec<Iter, Error = CodecError, Compact = B::Compact>
        + Codec<F::Response, Error = CodecError, Compact = B::Compact>
        + Codec<Input, Error = CodecError, Compact = B::Compact>
        + Codec<Vec<Output>, Error = CodecError, Compact = B::Compact>
        + Send
        + Clone
        + 'static,
    B::Id: GenerateId + Send + 'static,
    Err: std::error::Error + Send + Sync + 'static,
    CodecError: std::error::Error + Send + Sync + 'static,
    F::Error: Into<BoxDynError> + Send + 'static,
    F::Future: Send + 'static,
    B::Compact: Send + 'static,
    Input: Send + 'static,
    Output: Send + 'static,
    Iter: IntoIterator<Item = Input> + Send + 'static,
    Output: Serialize + DeserializeOwned,
{
    type Response = GoTo<StepResponse>;
    type Error = BoxDynError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx).map_err(|e| e.into())
    }

    fn call(&mut self, request: Task<B::Compact>) -> Self::Future {
        let filter_state: FilterState = match Metadata::extract(request.metadata()) {
            Ok(state) => state,
            Err(FilterStateError::MissingKey) => FilterState::Init,
            Err(err) => {
                return async move { Err(miju_core::error::AbortError::new(err).into()) }.boxed();
            }
        };
        let mut ctx = request.data().get::<StepContext<B>>().cloned().unwrap();
        let codec = ctx.backend.codec().clone();
        match filter_state {
            FilterState::Init => {
                // Handle unknown state
                async move {
                    let main_args: Vec<Input> = vec![];
                    let steps: Task<Iter> =
                        request.try_map_args(|arg| B::Codec::decode(&codec, &arg))?;
                    let steps = steps.args.into_iter().collect::<Vec<_>>();
                    #[cfg(feature = "tracing")]
                    tracing::debug!(step_count = ?steps.len(), "Enqueuing FilterMap steps");
                    let mut task_ids = Vec::new();
                    for step in steps {
                        let task_id = B::Id::generate();

                        let task = TaskBuilder::new(B::Codec::encode(&codec, &step)?)
                            .metadata(&WorkflowContext {
                                step_index: ctx.current_step,
                            })
                            .task_id(task_id.clone())
                            .metadata(&FilterState::SingleStep)
                            .build();
                        ctx.backend.send(task).await?;

                        task_ids.push(task_id);
                    }
                    let task_id = B::Id::generate();
                    let task = TaskBuilder::new(B::Codec::encode(&codec, &main_args)?)
                        .task_id(task_id.clone())
                        .metadata(&WorkflowContext {
                            step_index: ctx.current_step,
                        })
                        .metadata(&FilterContext { task_ids })
                        .metadata(&FilterState::Collector)
                        .build();

                    ctx.backend.send(task).await?;

                    Ok(GoTo::Done)
                }
                .boxed()
            }
            FilterState::SingleStep => {
                let fut = request
                    .try_map_args(|arg| B::Codec::decode(&codec, &arg))
                    .map(|step| self.service.call(step));
                async move {
                    let res = fut?.await.map_err(|e| e.into())?;
                    let response = StepResponse {
                        result: to_value(&res)
                            .map_err(|e| TaskSinkError::CodecError::<Err>(e.into()))?,
                        next_task_id: None,
                    };
                    // A null `Break` already means that the element was discarded.
                    if res.is_some() && response.result.is_null() {
                        return Ok(GoTo::Next(response));
                    }
                    Ok(GoTo::Break(response))
                }
                .boxed()
            }
            FilterState::Collector => {
                // Handle collector state
                async move {
                    let filter_ctx: FilterContext = Metadata::extract(request.metadata())?;
                    let results = ctx
                        .backend
                        .wait_for(filter_ctx.task_ids)
                        .collect::<Vec<_>>()
                        .await
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut res = Vec::new();
                    for result in results {
                        match result.take()? {
                            GoTo::Break(value) => {
                                res.extend(from_value::<Option<Output>>(value.result)?);
                            }
                            // A kept value whose JSON form is null.
                            GoTo::Next(value) if value.result.is_null() => {
                                res.push(from_value(value.result)?);
                            }
                            _ => {}
                        }
                    }
                    if res.is_empty() {
                        return Ok(GoTo::Break(StepResponse {
                            result: to_value(&res)
                                .map_err(|e| TaskSinkError::CodecError::<Err>(e.into()))?,
                            next_task_id: None,
                        }));
                    }

                    let next = handle_step_result(&mut ctx, GoTo::Next(res)).await?;
                    Ok(next)
                }
                .boxed()
            }
        }
    }
}

impl<F, Input, S, B, CodecError, SinkError, I, Output, Compact> Step<I, B>
    for FilterMapStep<F, S, I>
where
    I: IntoIterator<Item = Input> + Send + Sync + 'static,
    B: Backend<Error = SinkError>
        + WireFormatBackend<Compact = Compact>
        + BackendConfig
        + Send
        + Sync
        + 'static
        + Sink<Task<Compact>, Error = SinkError>
        + WaitForCompletion<GoTo<StepResponse>>
        + Unpin
        + Clone,
    F: Service<Task<Input>, Error = BoxDynError, Response = Option<Output>>
        + Send
        + Sync
        + 'static
        + Clone,
    S: Step<Vec<Output>, B>,
    Input: Send + Sync + 'static,
    F::Future: Send + 'static,
    F::Error: Into<BoxDynError> + Send + 'static,
    B::Codec: Codec<F::Response, Error = CodecError, Compact = B::Compact>
        + Codec<Input, Error = CodecError, Compact = B::Compact>
        + Send
        + Clone
        + 'static,
    CodecError: std::error::Error + Send + Sync + 'static,
    B::Id: GenerateId + Send + 'static + Clone,
    S::Response: Send + 'static,
    B::Compact: Send + 'static,
    SinkError: std::error::Error + Send + Sync + 'static,
    F::Response: Send + Serialize + 'static,
    B::Codec: Codec<Vec<Input>, Error = CodecError, Compact = B::Compact>
        + Codec<I, Error = CodecError, Compact = B::Compact>
        + Codec<F::Response, Error = CodecError, Compact = B::Compact>
        + Codec<Input, Error = CodecError, Compact = B::Compact>
        + Codec<Vec<Output>, Error = CodecError, Compact = B::Compact>
        + Sync
        + 'static,
    B::Id: GenerateId + Send + Sync + 'static,
    CodecError: std::error::Error + Send + Sync + 'static,
    F::Future: Send + 'static,
    B::Compact: Send + 'static,
    Output: Send + Serialize + 'static,
    B::Id: FromStr + Display,
    Output: Serialize + DeserializeOwned + 'static,
{
    type Response = Vec<F::Response>;
    type Error = F::Error;
    fn register(&mut self, ctx: &mut WorkflowRouter<B>) -> Result<(), BoxDynError> {
        let svc = SteppedService::new(FilterService {
            service: self.filter_map.clone(),
            _marker: PhantomData::<(B, Input, I)>,
        });
        let count = ctx.steps.len();
        ctx.steps.insert(count, svc);
        self.step.register(ctx)
    }
}

impl<Start, C, L, I: IntoIterator<Item = C>, B: Backend> SteppedFlow<Start, I, B, L> {
    /// Adds a filter and map step to the workflow.
    ///
    /// Each input element becomes a separate task. The handler returns
    /// `Some(output)` to keep a value and `None` to discard it. A collector waits
    /// for those tasks and passes their retained values to the next step.
    /// The backend must implement [`WaitForCompletion`] and record task results.
    /// Output order follows the result stream, not necessarily the input order.
    ///
    /// An empty input or a collection with no retained outputs currently returns
    /// [`GoTo::Break`] with an empty array and skips subsequent steps. A terminal
    /// nonempty collection returns [`GoTo::Done`], which does not retain outputs.
    ///
    /// An element task records its result as [`GoTo::Break`], with null for a
    /// discarded element. A kept value that serializes to null, such as `Some(())`
    /// or `Some(None)`, is recorded as [`GoTo::Next`] with null instead.
    ///
    /// Missing filter-state metadata starts a new collection; malformed filter-state
    /// metadata is rejected with an abort error. An
    /// invalid element payload returns a decoding error. Result-stream errors,
    /// child-result errors, and malformed collected values propagate. Other
    /// collected transitions are currently skipped.
    ///
    /// ```rust
    /// use miju_core::backend::ext::shared::Shared;
    /// use miju_workflow::{SteppedFlow, in_memory::InMemoryWorkflow};
    ///
    /// let flow = SteppedFlow::<Vec<u32>, Vec<u32>, Shared<InMemoryWorkflow<Vec<u32>>>>::new("even")
    ///     .filter_map(async |n: u32| (n % 2 == 0).then(|| n.to_string()))
    ///     .and_then(async |values: Vec<String>| values.len());
    /// ```
    #[allow(clippy::type_complexity)]
    pub fn filter_map<F, Output, FnArgs>(
        self,
        filter_map: F,
    ) -> SteppedFlow<Start, Vec<Output>, B, Stack<FilterMap<TaskFn<F, C, FnArgs>, I>, L>>
    where
        TaskFn<F, C, FnArgs>: Service<Task<C>, Response = Option<Output>>,
    {
        self.add_step(FilterMap {
            filter_map: task_fn(filter_map),
            _marker: PhantomData,
        })
    }
}
