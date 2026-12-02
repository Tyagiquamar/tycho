use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use tycho_common::{
    models::{Chain, PaginationParams},
    storage::{StorageError, WithTotal},
};

use crate::postgres::{
    count_to_i64, instance::gateway::PostgresGatewayNew, page_window, schema::protocol_system,
    PostgresError,
};

impl PostgresGatewayNew {
    /// Returns the names of the protocol systems with an active instance, sorted, and the number
    /// of such protocol systems on all pages.
    ///
    /// - `pagination_params`: the page to return. Without it, all names are returned.
    ///
    /// A protocol system without an active instance is left out. `NotFound` for an unknown chain.
    pub async fn get_protocol_systems(
        &self,
        chain: &Chain,
        pagination_params: Option<&PaginationParams>,
        conn: &mut AsyncPgConnection,
    ) -> Result<WithTotal<Vec<String>>, StorageError> {
        self.get_chain_id(chain)?;
        let names: Vec<String> = protocol_system::table
            .filter(protocol_system::active_instance_id.is_not_null())
            .order_by(protocol_system::name)
            .select(protocol_system::name)
            .load(conn)
            .await
            .map_err(PostgresError::from)?;

        let total = count_to_i64(names.len());
        let entity = match pagination_params {
            Some(params) => {
                let (offset, limit) = page_window(params)?;
                names
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .collect()
            }
            None => names,
        };
        Ok(WithTotal { total: Some(total), entity })
    }
}
