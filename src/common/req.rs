use std::collections::HashMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default)]
pub struct Pagination {
    pub page: usize,
    pub limit: usize,

    // 使用HashMap捕获所有其他查询参数作为搜索条件
    #[serde(flatten)]
    pub filters: HashMap<String, String>,
}

impl Default for Pagination {
    fn default() -> Self {
        Pagination {
            page: 1,
            limit: 10,
            filters: HashMap::new(),
        }
    }
}

impl Pagination {
    pub fn offset(&self) -> usize {
        (self.page - 1) * self.limit
    }
    pub fn get_filter(&self, key: &str) -> Option<&String> {
        self.filters.get(key)
    }
}
