use std::borrow::Cow;

use crate::comm::proto;
use crate::error::Result;
use crate::time::{Timestamp, TimestampRange};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Operator {
    Eq,
    Neq,
    Lt,
    Leq,
    Gt,
    Geq,
    Between,
    Outside,
    In,
    Match,
    Ex,
    Nex,
    #[doc(hidden)]
    Unsupported(i32),
}

impl Operator {
    #[doc(hidden)]
    pub fn from_proto(value: i32) -> Self {
        use proto::query::Operator as P;
        match P::try_from(value) {
            Ok(P::Eq) => Self::Eq,
            Ok(P::Ne) => Self::Neq,
            Ok(P::Lt) => Self::Lt,
            Ok(P::Le) => Self::Leq,
            Ok(P::Gt) => Self::Gt,
            Ok(P::Ge) => Self::Geq,
            Ok(P::Between) => Self::Between,
            Ok(P::Outside) => Self::Outside,
            Ok(P::In) => Self::In,
            Ok(P::Match) => Self::Match,
            Ok(P::Ex) => Self::Ex,
            Ok(P::Nex) => Self::Nex,
            Ok(P::Unspecified) | Err(_) => Self::Unsupported(value),
        }
    }

    pub(crate) fn to_proto(self) -> i32 {
        use proto::query::Operator as P;
        match self {
            Self::Eq => P::Eq as i32,
            Self::Neq => P::Ne as i32,
            Self::Lt => P::Lt as i32,
            Self::Leq => P::Le as i32,
            Self::Gt => P::Gt as i32,
            Self::Geq => P::Ge as i32,
            Self::Between => P::Between as i32,
            Self::Outside => P::Outside as i32,
            Self::In => P::In as i32,
            Self::Match => P::Match as i32,
            Self::Ex => P::Ex as i32,
            Self::Nex => P::Nex as i32,
            Self::Unsupported(value) => value,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Aggregator {
    Max,
    Min,
    Range,
    Count,
    CountValid,
    Mean,
    Var,
    Std,
    First,
    Last,
    Rate,
    #[doc(hidden)]
    Unsupported(i32),
}

impl Aggregator {
    #[doc(hidden)]
    pub fn from_proto(value: i32) -> Self {
        use proto::query::Aggregator as P;
        match P::try_from(value) {
            Ok(P::Max) => Self::Max,
            Ok(P::Min) => Self::Min,
            Ok(P::Range) => Self::Range,
            Ok(P::Count) => Self::Count,
            Ok(P::CountValid) => Self::CountValid,
            Ok(P::Mean) => Self::Mean,
            Ok(P::Var) => Self::Var,
            Ok(P::Std) => Self::Std,
            Ok(P::First) => Self::First,
            Ok(P::Last) => Self::Last,
            Ok(P::Rate) => Self::Rate,
            Ok(P::P50 | P::P90 | P::P99 | P::Unspecified) | Err(_) => Self::Unsupported(value),
        }
    }

    pub(crate) fn to_proto(self) -> i32 {
        use proto::query::Aggregator as P;
        match self {
            Self::Max => P::Max as i32,
            Self::Min => P::Min as i32,
            Self::Range => P::Range as i32,
            Self::Count => P::Count as i32,
            Self::CountValid => P::CountValid as i32,
            Self::Mean => P::Mean as i32,
            Self::Var => P::Var as i32,
            Self::Std => P::Std as i32,
            Self::First => P::First as i32,
            Self::Last => P::Last as i32,
            Self::Rate => P::Rate as i32,
            Self::Unsupported(value) => value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Integer(i64),
    Float(f64),
    Text(String),
    Boolean(bool),
    IntegerArray(Vec<i64>),
    FloatArray(Vec<f64>),
    TextArray(Vec<String>),
    BooleanArray(Vec<bool>),
}

impl Value {
    pub(crate) fn to_proto(&self) -> proto::query::Value {
        use proto::query::value::Kind;
        let kind = match self {
            Self::Integer(v) => Kind::Integer(*v),
            Self::Float(v) => Kind::Float(*v),
            Self::Text(v) => Kind::Text(v.clone()),
            Self::Boolean(v) => Kind::Boolean(*v),
            Self::IntegerArray(values) => Kind::IntegerArray(proto::query::IntegerArray {
                values: values.clone(),
            }),
            Self::FloatArray(values) => Kind::FloatArray(proto::query::FloatArray {
                values: values.clone(),
            }),
            Self::TextArray(values) => Kind::TextArray(proto::query::TextArray {
                values: values.clone(),
            }),
            Self::BooleanArray(values) => Kind::BooleanArray(proto::query::BooleanArray {
                values: values.clone(),
            }),
        };
        proto::query::Value { kind: Some(kind) }
    }
}

macro_rules! value_from {
    ($variant:ident, $array:ident, $convert:expr, $($source:ty),+) => {$(
        impl From<$source> for Value {
            fn from(value: $source) -> Self {
                Self::$variant($convert(value))
            }
        }

        impl From<Vec<$source>> for Value {
            fn from(values: Vec<$source>) -> Self {
                Self::$array(values.into_iter().map($convert).collect())
            }
        }

        impl<const N: usize> From<[$source; N]> for Value {
            fn from(values: [$source; N]) -> Self {
                Self::$array(values.into_iter().map($convert).collect())
            }
        }
    )+};
}

value_from!(Integer, IntegerArray, i64::from, i64, i32, u32);
value_from!(Float, FloatArray, f64::from, f64, f32);
value_from!(Boolean, BooleanArray, bool::from, bool);
value_from!(Text, TextArray, String::from, String, &str);
value_from!(Integer, IntegerArray, Timestamp::as_ns, Timestamp);

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Operand {
    None,
    One(Value),
    Pair(Value, Value),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub(crate) op: Operator,
    pub(crate) operand: Operand,
}

impl Condition {
    pub fn new(op: Operator, value: Option<Value>) -> Self {
        let operand = value.map_or(Operand::None, Operand::One);
        Self { op, operand }
    }

    fn one(op: Operator, value: Value) -> Self {
        Self {
            op,
            operand: Operand::One(value),
        }
    }

    fn pair(op: Operator, min: Value, max: Value) -> Self {
        Self {
            op,
            operand: Operand::Pair(min, max),
        }
    }

    pub fn eq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Eq, value.into())
    }

    pub fn neq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Neq, value.into())
    }

    pub fn lt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Lt, value.into())
    }

    pub fn leq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Leq, value.into())
    }

    pub fn gt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Gt, value.into())
    }

    pub fn geq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Geq, value.into())
    }

    pub fn between<T: Into<Value>>(min: T, max: T) -> Self {
        Self::pair(Operator::Between, min.into(), max.into())
    }

    pub fn outside<T: Into<Value>>(min: T, max: T) -> Self {
        Self::pair(Operator::Outside, min.into(), max.into())
    }

    pub fn in_(values: impl Into<Value>) -> Self {
        Self::one(Operator::In, values.into())
    }

    pub fn match_(pattern: impl Into<String>) -> Self {
        Self::one(Operator::Match, Value::Text(pattern.into()))
    }

    pub fn ex(exists: bool) -> Self {
        let op = if exists { Operator::Ex } else { Operator::Nex };
        Self {
            op,
            operand: Operand::None,
        }
    }

    pub fn operator(&self) -> Operator {
        self.op
    }

    pub(crate) fn to_proto(&self) -> proto::query::Condition {
        let value = match &self.operand {
            Operand::None => None,
            Operand::One(value) => Some(value.to_proto()),
            Operand::Pair(min, max) => pair_value(min, max).map(|value| value.to_proto()),
        };
        proto::query::Condition {
            op: self.op.to_proto(),
            value,
        }
    }
}

pub(crate) fn pair_value(min: &Value, max: &Value) -> Option<Value> {
    Some(match (min, max) {
        (Value::Integer(a), Value::Integer(b)) => Value::IntegerArray(vec![*a, *b]),
        (Value::Float(a), Value::Float(b)) => Value::FloatArray(vec![*a, *b]),
        (Value::Text(a), Value::Text(b)) => Value::TextArray(vec![a.clone(), b.clone()]),
        (Value::Boolean(a), Value::Boolean(b)) => Value::BooleanArray(vec![*a, *b]),
        _ => return None,
    })
}

#[derive(Debug, Clone)]
pub struct QueryableField {
    path: String,
    aggregator: Option<Aggregator>,
}

impl QueryableField {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            aggregator: None,
        }
    }

    fn aggregated(mut self, aggregator: Aggregator) -> Self {
        self.aggregator = Some(aggregator);
        self
    }

    fn expression(self, condition: Condition) -> QueryExpression {
        QueryExpression {
            field: self.path,
            aggregator: self.aggregator,
            condition,
        }
    }

    pub fn max(self) -> Self {
        self.aggregated(Aggregator::Max)
    }

    pub fn min(self) -> Self {
        self.aggregated(Aggregator::Min)
    }

    pub fn range(self) -> Self {
        self.aggregated(Aggregator::Range)
    }

    pub fn count(self) -> Self {
        self.aggregated(Aggregator::Count)
    }

    pub fn count_valid(self) -> Self {
        self.aggregated(Aggregator::CountValid)
    }

    pub fn mean(self) -> Self {
        self.aggregated(Aggregator::Mean)
    }

    pub fn var(self) -> Self {
        self.aggregated(Aggregator::Var)
    }

    pub fn std(self) -> Self {
        self.aggregated(Aggregator::Std)
    }

    pub fn first(self) -> Self {
        self.aggregated(Aggregator::First)
    }

    pub fn last(self) -> Self {
        self.aggregated(Aggregator::Last)
    }

    pub fn rate(self) -> Self {
        self.aggregated(Aggregator::Rate)
    }

    pub fn eq(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::eq(value))
    }

    pub fn neq(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::neq(value))
    }

    pub fn lt(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::lt(value))
    }

    pub fn leq(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::leq(value))
    }

    pub fn gt(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::gt(value))
    }

    pub fn geq(self, value: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::geq(value))
    }

    pub fn between<T: Into<Value>>(self, min: T, max: T) -> QueryExpression {
        self.expression(Condition::between(min, max))
    }

    pub fn outside<T: Into<Value>>(self, min: T, max: T) -> QueryExpression {
        self.expression(Condition::outside(min, max))
    }

    pub fn in_(self, values: impl Into<Value>) -> QueryExpression {
        self.expression(Condition::in_(values))
    }

    pub fn match_(self, pattern: impl Into<String>) -> QueryExpression {
        self.expression(Condition::match_(pattern))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryExpression {
    pub(crate) field: String,
    pub(crate) aggregator: Option<Aggregator>,
    pub(crate) condition: Condition,
}

impl QueryExpression {
    pub fn new(
        field: impl Into<String>,
        aggregator: Option<Aggregator>,
        condition: Condition,
    ) -> Self {
        Self {
            field: field.into(),
            aggregator,
            condition,
        }
    }

    pub fn field(&self) -> &str {
        &self.field
    }

    pub fn aggregator(&self) -> Option<Aggregator> {
        self.aggregator
    }

    pub fn condition(&self) -> &Condition {
        &self.condition
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum CatalogKey {
    Name,
    CreatedAt,
    OntologyTag,
    SerializationFormat,
    Metadata(String),
    Unknown(String),
}

impl CatalogKey {
    fn parse(key: &str, topic: bool) -> Self {
        match key {
            "name" => Self::Name,
            "created_at_ns" => Self::CreatedAt,
            "ontology_tag" if topic => Self::OntologyTag,
            "serialization_format" if topic => Self::SerializationFormat,
            _ => match key.strip_prefix("user_metadata.") {
                Some(name) => Self::Metadata(name.to_owned()),
                None => Self::Unknown(key.to_owned()),
            },
        }
    }

    pub(crate) fn name(&self) -> Cow<'_, str> {
        match self {
            Self::Name => "name".into(),
            Self::CreatedAt => "created_at_ns".into(),
            Self::OntologyTag => "ontology_tag".into(),
            Self::SerializationFormat => "serialization_format".into(),
            Self::Metadata(key) => format!("user_metadata.{key}").into(),
            Self::Unknown(key) => key.as_str().into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Entry {
    Condition(Condition),
    Created(TimestampRange),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct QuerySequence {
    pub(crate) entries: Vec<(CatalogKey, Entry)>,
}

impl QuerySequence {
    pub fn new() -> Self {
        Self::default()
    }

    fn push(mut self, key: CatalogKey, entry: Entry) -> Self {
        self.entries.push((key, entry));
        self
    }

    pub fn with_name(self, name: impl Into<String>) -> Self {
        self.push(
            CatalogKey::Name,
            Entry::Condition(Condition::eq(name.into())),
        )
    }

    pub fn with_name_match(self, pattern: impl Into<String>) -> Self {
        self.push(
            CatalogKey::Name,
            Entry::Condition(Condition::match_(pattern)),
        )
    }

    pub fn with_created_timestamp(self, range: impl Into<TimestampRange>) -> Self {
        self.push(CatalogKey::CreatedAt, Entry::Created(range.into()))
    }

    pub fn with_user_metadata(self, key: impl Into<String>, condition: Condition) -> Self {
        self.push(
            CatalogKey::Metadata(key.into()),
            Entry::Condition(condition),
        )
    }

    #[doc(hidden)]
    pub fn with_condition(self, key: &str, condition: Condition) -> Self {
        self.push(CatalogKey::parse(key, false), Entry::Condition(condition))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryTopic {
    pub(crate) entries: Vec<(CatalogKey, Entry)>,
}

impl QueryTopic {
    pub fn new() -> Self {
        Self::default()
    }

    fn push(mut self, key: CatalogKey, entry: Entry) -> Self {
        self.entries.push((key, entry));
        self
    }

    pub fn with_name(self, name: impl Into<String>) -> Self {
        self.push(
            CatalogKey::Name,
            Entry::Condition(Condition::eq(name.into())),
        )
    }

    pub fn with_name_match(self, pattern: impl Into<String>) -> Self {
        self.push(
            CatalogKey::Name,
            Entry::Condition(Condition::match_(pattern)),
        )
    }

    pub fn with_ontology_tag(self, ontology_tag: impl Into<String>) -> Self {
        self.push(
            CatalogKey::OntologyTag,
            Entry::Condition(Condition::eq(ontology_tag.into())),
        )
    }

    pub fn with_created_timestamp(self, range: impl Into<TimestampRange>) -> Self {
        self.push(CatalogKey::CreatedAt, Entry::Created(range.into()))
    }

    pub fn with_user_metadata(self, key: impl Into<String>, condition: Condition) -> Self {
        self.push(
            CatalogKey::Metadata(key.into()),
            Entry::Condition(condition),
        )
    }

    #[doc(hidden)]
    pub fn with_condition(self, key: &str, condition: Condition) -> Self {
        self.push(CatalogKey::parse(key, true), Entry::Condition(condition))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryOntologyCatalog {
    pub(crate) expressions: Vec<QueryExpression>,
}

impl QueryOntologyCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_expression(mut self, expression: QueryExpression) -> Self {
        self.expressions.push(expression);
        self
    }

    pub fn expressions(&self) -> &[QueryExpression] {
        &self.expressions
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    pub(crate) sequence: Option<QuerySequence>,
    pub(crate) topic: Option<QueryTopic>,
    pub(crate) ontology: Option<QueryOntologyCatalog>,
    pub(crate) repeated: Option<&'static str>,
}

impl Query {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append(mut self, part: impl QueryPart) -> Self {
        part.append_to(&mut self);
        self
    }

    fn set<T>(
        slot: &mut Option<T>,
        value: T,
        name: &'static str,
        repeated: &mut Option<&'static str>,
    ) {
        if slot.is_some() {
            repeated.get_or_insert(name);
        }
        *slot = Some(value);
    }

    pub fn check(&self) -> Result<()> {
        super::check::check(self)
    }
}

mod sealed {
    pub trait Sealed {}
}

pub trait QueryPart: sealed::Sealed {
    #[doc(hidden)]
    fn append_to(self, query: &mut Query);
}

impl sealed::Sealed for QuerySequence {}
impl sealed::Sealed for QueryTopic {}
impl sealed::Sealed for QueryOntologyCatalog {}

impl QueryPart for QuerySequence {
    fn append_to(self, query: &mut Query) {
        Query::set(
            &mut query.sequence,
            self,
            "QuerySequence",
            &mut query.repeated,
        );
    }
}

impl QueryPart for QueryTopic {
    fn append_to(self, query: &mut Query) {
        Query::set(&mut query.topic, self, "QueryTopic", &mut query.repeated);
    }
}

impl QueryPart for QueryOntologyCatalog {
    fn append_to(self, query: &mut Query) {
        Query::set(
            &mut query.ontology,
            self,
            "QueryOntologyCatalog",
            &mut query.repeated,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builders() {
        let query = Query::new()
            .append(QuerySequence::new().with_name_match("run_*"))
            .append(
                QueryTopic::new()
                    .with_ontology_tag("IMU")
                    .with_user_metadata("robot", Condition::eq("galileo")),
            )
            .append(
                QueryOntologyCatalog::new()
                    .with_expression(QueryableField::new("IMU.acceleration.z").gt(11.0))
                    .with_expression(QueryableField::new("IMU.acceleration.z").max().lt(40)),
            );
        let catalog = query.ontology.as_ref().unwrap();
        assert_eq!(catalog.expressions().len(), 2);
        assert_eq!(catalog.expressions()[1].aggregator(), Some(Aggregator::Max));
        assert_eq!(catalog.expressions()[1].condition(), &Condition::lt(40_i64));
        assert_eq!(query.topic.as_ref().unwrap().entries.len(), 2);
        assert_eq!(query.repeated, None);
    }

    #[test]
    fn value_kinds() {
        assert_eq!(Value::from(3), Value::Integer(3));
        assert_eq!(Value::from(2.5_f32), Value::Float(2.5));
        assert_eq!(Value::from([1, 2]), Value::IntegerArray(vec![1, 2]));
        assert_eq!(
            Value::from(vec!["a", "b"]),
            Value::TextArray(vec!["a".into(), "b".into()])
        );
        assert_eq!(Value::from(Timestamp::from_ns(7)), Value::Integer(7));
    }

    #[test]
    fn proto_codes() {
        for code in 0..16 {
            assert_eq!(Operator::from_proto(code).to_proto(), code);
            assert_eq!(Aggregator::from_proto(code).to_proto(), code);
        }
        assert_eq!(Operator::from_proto(2), Operator::Neq);
        assert_eq!(Aggregator::from_proto(11), Aggregator::Unsupported(11));
        assert_eq!(Aggregator::from_proto(14), Aggregator::Count);
    }

    #[test]
    fn part_twice() {
        let query = Query::new()
            .append(QuerySequence::new().with_name("a"))
            .append(QuerySequence::new().with_name("b"));
        assert_eq!(query.repeated, Some("QuerySequence"));
    }
}
