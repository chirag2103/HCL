import time


class QueryFailed(RuntimeError):
    pass


class Athena:
    def __init__(self, client, workgroup, database):
        self.client = client
        self.workgroup = workgroup
        self.database = database

    def run(self, sql, *, results=True):
        options = {}
        if results:
            options["ResultReuseConfiguration"] = {"ResultReuseByAgeConfiguration": {"Enabled": False}}
        query_id = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self.database, "Catalog": "AwsDataCatalog"},
            WorkGroup=self.workgroup,
            **options,
        )["QueryExecutionId"]
        deadline = time.monotonic() + 300
        while True:
            result = self.client.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
            state = result["Status"]["State"]
            if state == "SUCCEEDED":
                return {
                    "query_id": query_id,
                    "bytes_scanned": result.get("Statistics", {}).get("DataScannedInBytes", 0),
                    "rows": list(self.rows(query_id)) if results else [],
                }
            if state in {"FAILED", "CANCELLED"}:
                reason = result["Status"].get("StateChangeReason", "")
                raise QueryFailed(f"Athena query {query_id} {state}: {reason}")
            if time.monotonic() >= deadline:
                raise QueryFailed(f"Athena query {query_id} is still {state} after five minutes")
            time.sleep(2)

    def rows(self, query_id):
        paginator = self.client.get_paginator("get_query_results")
        first = True
        for page in paginator.paginate(QueryExecutionId=query_id):
            result_set = page["ResultSet"]
            names = [column["Name"] for column in result_set["ResultSetMetadata"]["ColumnInfo"]]
            for row in result_set["Rows"]:
                if first:
                    first = False
                    continue
                values = [item.get("VarCharValue") for item in row["Data"]]
                yield {name: values[i] if i < len(values) else None for i, name in enumerate(names)}


def active_queries(client, workgroup, since_ms):
    """Find recent active queries, including one with a lost submission response."""
    pages = client.get_paginator("list_query_executions")
    for page in pages.paginate(WorkGroup=workgroup, PaginationConfig={"PageSize": 50}):
        identifiers = page["QueryExecutionIds"]
        if not identifiers:
            return
        result = client.batch_get_query_execution(QueryExecutionIds=identifiers)
        if result.get("UnprocessedQueryExecutionIds"):
            raise QueryFailed("Could not verify that earlier Athena query executions are terminal")
        for execution in result["QueryExecutions"]:
            status = execution["Status"]
            submitted = int(status["SubmissionDateTime"].timestamp() * 1000)
            if submitted >= since_ms and status["State"] in {"QUEUED", "RUNNING"}:
                yield execution["QueryExecutionId"]
