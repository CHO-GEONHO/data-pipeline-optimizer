#!/usr/bin/env python3
"""
Elasticsearch Worker
search_after 기반 병렬 쿼리 처리
"""

import logging
from typing import List, Dict, Optional
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ElasticsearchWorker:
    """search_after 병렬 처리 Worker"""
    
    BATCH_SIZE = 5000  # Sweet spot
    
    def __init__(self, es_client, index: str):
        self.es_client = es_client
        self.index = index
        self.checkpoint_file = "checkpoint.json"
        
    def query_with_search_after(
        self,
        query: Dict,
        sort: List[Dict],
        search_after: Optional[List] = None
    ) -> Dict:
        """
        Execute search_after query
        
        Args:
            query: Elasticsearch query DSL
            sort: Sort configuration
            search_after: Cursor from previous query
            
        Returns:
            Query results
        """
        body = {
            "size": self.BATCH_SIZE,
            "query": query,
            "sort": sort
        }
        
        if search_after:
            body["search_after"] = search_after
        
        response = self.es_client.search(index=self.index, body=body)
        return response
    
    def process_subnet(self, subnet: str) -> int:
        """
        Process all IPs in a subnet
        
        Args:
            subnet: CIDR notation (e.g., "10.0.0.0/24")
            
        Returns:
            Total count of processed documents
        """
        query = {
            "term": {
                "subnet": subnet
            }
        }
        
        sort = [
            {"_id": "asc"}
        ]
        
        search_after = self._load_checkpoint(subnet)
        total_count = 0
        
        while True:
            response = self.query_with_search_after(query, sort, search_after)
            hits = response["hits"]["hits"]
            
            if not hits:
                break
            
            # Process batch
            total_count += len(hits)
            
            # Save checkpoint (Spot VM 대응)
            search_after = hits[-1]["sort"]
            self._save_checkpoint(subnet, search_after)
            
            logger.debug(f"Processed {total_count} documents for {subnet}")
        
        logger.info(f"Completed {subnet}: {total_count} documents")
        return total_count
    
    def _save_checkpoint(self, subnet: str, cursor: List):
        """Save checkpoint for Spot VM recovery"""
        checkpoint = {
            "subnet": subnet,
            "cursor": cursor
        }
        with open(f"{self.checkpoint_file}.{subnet.replace('/', '_')}", 'w') as f:
            json.dump(checkpoint, f)
    
    def _load_checkpoint(self, subnet: str) -> Optional[List]:
        """Load checkpoint if exists"""
        try:
            with open(f"{self.checkpoint_file}.{subnet.replace('/', '_')}", 'r') as f:
                checkpoint = json.load(f)
                return checkpoint.get("cursor")
        except FileNotFoundError:
            return None
