import json

from .base_gql import BaseGQL
from pelican.config import logger


class GuppyGQL(BaseGQL):
    def __init__(self, node, hostname, access_token):
        super().__init__(node, hostname, access_token)

    def _count(self, filters=None):
        self.url = f"{self.hostname}/guppy/graphql"
        query = f"query($filter: JSON) {{ _aggregation {{ {self.node}(filter: $filter, accessibility: accessible) {{ _totalCount }} }} }}"
        query_json = {"query": query}
        if filters:
            query_json["variables"] = filters

        r = BaseGQL._execute(self, query_json)
        try:
            count = r["data"]["_aggregation"][self.node]["_totalCount"]
        except KeyError:
            count = 0
        return count

    def _download_endpoint(self, filters=None):
        logger.info("fallback to /download endpoint")
        self.url = f"{self.hostname}/guppy/download"
        query = {
            "type": self.node,
            "fields": [f"_{self.node}_id"],
            "accessibility": "accessible",
        }
        if filters:
            query.update(json.loads(filters))

        r = BaseGQL._send_request(self, query)
        return r

    def _graphql_endpoint(self, filters=None):
        self.url = f"{self.hostname}/guppy/graphql"
        query = f"query($filter: JSON) {{ {self.node}(first: 10000, filter: $filter, accessibility: accessible) {{ _{self.node}_id }} }}"
        query_json = {"query": query}
        if filters:
            query_json["variables"] = filters
        r = BaseGQL._execute(self, query_json)
        try:
            r = r["data"][self.node]
        except KeyError:
            r = []
        return r

    def auth_resource_paths(self, filters: str) -> list[str]:
        """
        Get the distinct `auth_resource_path` of every record that matches the filter.

        Guppy pages through every distinct value of a text aggregation, so the
        result is complete for any number of records.

        Args:
            filters (str): JSON object with the Guppy `filter`, as passed to `execute`.

        Returns:
            list[str]: The sorted authz resource paths.

        Raises:
            Exception: If Guppy returns an error status.
            ValueError: If Guppy returns no aggregation, for example on a query error.
        """
        self.url = f"{self.hostname}/guppy/graphql"
        query = f"query($filter: JSON) {{ _aggregation {{ {self.node}(filter: $filter, accessibility: accessible) {{ auth_resource_path {{ histogram {{ key }} }} }} }} }}"
        r = BaseGQL._execute(self, {"query": query, "variables": filters})
        try:
            buckets = r["data"]["_aggregation"][self.node]["auth_resource_path"][
                "histogram"
            ]
        except (KeyError, TypeError):
            raise ValueError(
                f"Guppy returned no auth_resource_path aggregation: {r.get('errors')}"
            ) from None
        # A commons with `aggregationIncludeMissingData` adds a bucket for records
        # with no path, keyed by its missing-data alias instead of an authz path.
        return sorted(
            bucket["key"]
            for bucket in buckets
            if isinstance(bucket["key"], str) and bucket["key"].startswith("/")
        )

    def execute(self, filters=None):
        count = self._count(filters)
        # Elasticsearch has a default limitation of 10000 for search results
        # https://www.elastic.co/guide/en/elasticsearch/reference/master/search-request-body.html#request-body-search-from-size
        # therefore, Pelican will use Guppy 'download' endpoint
        guppy_max_size = 10000
        r = (
            self._download_endpoint(filters)
            if count > guppy_max_size
            else self._graphql_endpoint(filters)
        )
        try:
            ids = [item[f"_{self.node}_id"] for item in r]
        except KeyError:
            ids = []
        return ids
