// use tandem_schema::Table;

// use crate::{Bundle, Router, router::Kind};

// #[derive(Debug, serde::Serialize, serde::Deserialize)]
// struct Query {
//     select: Vec<String>,
//     filter: Vec<String>,
//     order: Vec<String>,
//     limit: Option<usize>,
// }

// #[derive(Debug, serde::Serialize, serde::Deserialize)]
// struct Get {
//     select: Vec<String>,
//     filter: Vec<String>,
// }

// #[derive(Debug, serde::Serialize, serde::Deserialize)]
// struct Update {
//     key: Vec<String>,
//     set: Vec<String>,
// }

// #[derive(Debug, serde::Serialize, serde::Deserialize)]
// struct Insert {
//     set: Vec<String>,
// }

// fn query(t: Table) -> impl Bundle {
//     move |mut router: Router| {
//         // Ok(serde_json::Value::Null)

//         router.add(format!("{}.query", t.name), Kind::Query, |cx, db, args| {
//             let q: Query = serde_json::from_value(args)?;
//             // db

//             Ok(serde_json::Value::Null)
//         })
//     }
// }
