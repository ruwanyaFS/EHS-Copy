# api/mcp_powered_bigquery.py - True MCP-Powered System
# Uses MCP capabilities for everything - no hardcoding assumptions

import os
import logging
import json
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List, Tuple, Optional
import asyncio

from .bigquery_mcp import bigquery_mcp

logger = logging.getLogger(__name__)

class MCPPoweredIntelligence:
    """
    True MCP-Powered System:
    - Uses MCP to discover all table structures
    - Uses MCP to get actual schemas
    - Generates SQL based on real column names
    - No hardcoded assumptions about column names
    """
    
    def __init__(self):
        # Lightweight caching - only cache for 10 minutes to stay fresh
        self.schema_cache = {}
        self.table_cache = {}
        self.cache_ttl = timedelta(minutes=10)
        self.last_discovery = {}
    
    def _is_cache_valid(self, cache_key: str) -> bool:
        """Check if cache is still valid"""
        if cache_key not in self.last_discovery:
            return False
        return datetime.now() - self.last_discovery[cache_key] < self.cache_ttl
    
    def _update_cache_timestamp(self, cache_key: str):
        """Update cache timestamp"""
        self.last_discovery[cache_key] = datetime.now()

    async def intelligent_table_selection(self, question: str) -> Tuple[str, Tuple[str, str, str]]:
        """
        MCP-POWERED MAIN FUNCTION:
        1. Fast semantic analysis (rule-based)
        2. Get tables using MCP
        3. Score tables based on names and question
        4. Use MCP to get REAL schema for selected table
        5. Generate SQL based on ACTUAL column names
        """
        
        selection_start = time.time()
        
        # Step 1: Analyze question (no MCP needed)
        question_analysis = self._analyze_question_semantics(question)
        logger.info(f"Question analysis: platforms={question_analysis['platforms']}, types={question_analysis['data_types']}")
        
        # Step 2: Get available tables via MCP
        discovery_start = time.time()
        available_tables = await self._discover_tables_via_mcp()
        logger.info(f"MCP table discovery took: {time.time() - discovery_start:.3f}s")
        
        # Step 3: Score tables based on semantic analysis
        scoring_start = time.time()
        scored_tables = self._score_tables_semantically(question_analysis, available_tables)
        logger.info(f"Table scoring took: {time.time() - scoring_start:.3f}s")
        
        if not scored_tables:
            raise Exception("No suitable tables found via MCP discovery")
        
        # Step 4: Get REAL schema for top candidate via MCP
        project, dataset, table, score = scored_tables[0]
        logger.info(f"MCP selected: {project}.{dataset}.{table} (score: {score})")
        
        schema_start = time.time()
        table_schema = await self._get_real_schema_via_mcp(project, dataset, table)
        logger.info(f"MCP schema retrieval took: {time.time() - schema_start:.3f}s")
        
        # Step 5: Generate SQL using REAL column names from MCP
        sql_start = time.time()
        sql_query = await self._generate_mcp_aware_sql(
            question, project, dataset, table, table_schema, question_analysis
        )
        logger.info(f"MCP-aware SQL generation took: {time.time() - sql_start:.3f}s")
        
        total_time = time.time() - selection_start
        logger.info(f"TOTAL MCP-POWERED PROCESSING: {total_time:.3f}s")
        
        return sql_query, (project, dataset, table)

    def _analyze_question_semantics(self, question: str) -> Dict[str, Any]:
        """Fast rule-based semantic analysis"""
        question_lower = question.lower()
        
        # Platform detection patterns
        platform_patterns = {
            'shipstation': ['shipstation', 'shipping', 'shipments', 'orders shipped', 'fulfillment'],
            'google_ads': ['google ads', 'gads', 'adwords', 'google advertising'],
            'microsoft_ads': ['microsoft ads', 'msads', 'bing ads', 'microsoft advertising'],
            'facebook_ads': ['facebook ads', 'meta ads', 'instagram ads'],
            'analytics': ['analytics', 'ga4', 'google analytics', 'traffic'],
            'consolidated': ['consolidated', 'dashboard', 'summary', 'overview']
        }
        
        # Data type detection
        data_type_patterns = {
            'orders': ['order', 'orders', 'purchase', 'sales', 'transaction'],
            'campaigns': ['campaign', 'campaigns', 'advertising', 'ads'],
            'performance': ['performance', 'metrics', 'roas', 'ctr', 'cpc'],
            'geographical': ['state', 'city', 'location', 'where', 'ship to', 'geography']
        }
        
        # Detect platforms
        detected_platforms = []
        for platform, keywords in platform_patterns.items():
            if any(keyword in question_lower for keyword in keywords):
                detected_platforms.append(platform)
        
        # Detect data types
        detected_types = []
        for data_type, keywords in data_type_patterns.items():
            if any(keyword in question_lower for keyword in keywords):
                detected_types.append(data_type)
        
        # Time range extraction
        days = self._extract_time_range(question_lower)
        
        return {
            'platforms': detected_platforms,
            'data_types': detected_types,
            'days': days,
            'is_geographical': 'geographical' in detected_types,
            'question_words': question_lower.split()
        }

    async def _discover_tables_via_mcp(self) -> Dict[str, Dict[str, List[str]]]:
        """Use MCP to discover all available tables"""
        cache_key = "mcp_tables"
        
        if self._is_cache_valid(cache_key) and cache_key in self.table_cache:
            logger.info("Using cached MCP table discovery")
            return self.table_cache[cache_key]
        
        logger.info("Fresh MCP table discovery...")
        
        all_tables = {}
        project = os.getenv("GOOGLE_CLOUD_PROJECT", "data-tables-for-zoho")
        
        try:
            # Use MCP to list datasets
            datasets_result = await bigquery_mcp.list_dataset_ids(project)
            datasets = self._extract_names_from_mcp_result(datasets_result)
            
            all_tables[project] = {}
            
            # Use MCP to list tables in each dataset
            for dataset in datasets:
                tables_result = await bigquery_mcp.list_table_ids(dataset, project)
                tables = self._extract_names_from_mcp_result(tables_result)
                all_tables[project][dataset] = tables
                logger.info(f"MCP found {len(tables)} tables in {dataset}")
            
            # Cache the results
            self.table_cache[cache_key] = all_tables
            self._update_cache_timestamp(cache_key)
            
        except Exception as e:
            logger.error(f"MCP table discovery failed: {e}")
            all_tables = {project: {}}
        
        return all_tables

    def _score_tables_semantically(self, analysis: Dict, available_tables: Dict) -> List[Tuple[str, str, str, float]]:
        """Score tables based on semantic analysis and table names"""
        scored_tables = []
        
        for project, datasets in available_tables.items():
            for dataset, tables in datasets.items():
                for table in tables:
                    score = self._calculate_table_score(analysis, table)
                    if score > 0:
                        scored_tables.append((project, dataset, table, score))
        
        # Sort by score (highest first)
        scored_tables.sort(key=lambda x: x[3], reverse=True)
        
        # Log top candidates
        logger.info("MCP-scored table candidates:")
        for proj, ds, table, score in scored_tables[:5]:
            logger.info(f"  {proj}.{ds}.{table}: {score:.1f} points")
        
        return scored_tables

    def _calculate_table_score(self, analysis: Dict, table_name: str) -> float:
        """Calculate semantic table score"""
        score = 0.0
        table_lower = table_name.lower()
        
        # Platform-specific scoring
        platform_table_patterns = {
            'shipstation': {
                'positive': ['shipstation', 'ship', 'order', 'fulfillment'],
                'negative': ['gads', 'google', 'microsoft', 'facebook', 'analytics']
            },
            'google_ads': {
                'positive': ['gads', 'google', 'ads'],
                'negative': ['shipstation', 'microsoft', 'facebook']
            },
            'microsoft_ads': {
                'positive': ['msads', 'microsoft', 'bing'],
                'negative': ['gads', 'google', 'facebook', 'shipstation']
            },
            'consolidated': {
                'positive': ['consolidated', 'master', 'summary'],
                'negative': []
            }
        }
        
        # Score based on detected platforms
        for platform in analysis['platforms']:
            if platform in platform_table_patterns:
                patterns = platform_table_patterns[platform]
                
                # Negative scoring (exclusion)
                for negative in patterns['negative']:
                    if negative in table_lower:
                        score -= 50.0  # Strong penalty
                        
                # Positive scoring (inclusion)
                for positive in patterns['positive']:
                    if positive in table_lower:
                        score += 30.0  # Strong bonus
        
        # Data type scoring
        data_type_patterns = {
            'orders': ['order', 'sales', 'purchase', 'transaction'],
            'campaigns': ['campaign', 'ads', 'advertising'],
            'performance': ['performance', 'metrics', 'daily', 'report']
        }
        
        for data_type in analysis['data_types']:
            if data_type in data_type_patterns:
                for pattern in data_type_patterns[data_type]:
                    if pattern in table_lower:
                        score += 10.0
        
        # General keyword matching
        for word in analysis['question_words']:
            if len(word) > 3 and word in table_lower:
                score += 2.0
        
        # Prefer daily/detailed tables
        if any(word in table_lower for word in ['daily', 'detail', 'report']):
            score += 5.0
        
        return score

    async def _get_real_schema_via_mcp(self, project: str, dataset: str, table: str) -> Dict:
        """Get REAL table schema using MCP - no assumptions"""
        cache_key = f"schema_{project}_{dataset}_{table}"
        
        if self._is_cache_valid(cache_key) and cache_key in self.schema_cache:
            logger.info(f"Using cached schema for {table}")
            return self.schema_cache[cache_key]
        
        logger.info(f"Getting REAL schema via MCP for {table}...")
        
        try:
            # Method 1: Try MCP get_table_info first
            table_info_result = await bigquery_mcp.get_table_info(dataset, table, project)
            
            if table_info_result and 'content' in table_info_result and table_info_result['content']:
                schema_text = table_info_result['content'][0].get('text', '')
                if schema_text:
                    schema_data = json.loads(schema_text)
                    
                    parsed_schema = {
                        'columns': [],
                        'column_names': [],
                        'date_columns': [],
                        'numeric_columns': [],
                        'string_columns': [],
                        'discovery_method': 'mcp_table_info'
                    }
                    
                    for field in schema_data.get('Schema', []):
                        col_name = field.get('Name', '')
                        col_type = field.get('Type', '').upper()
                        
                        if col_name:
                            parsed_schema['column_names'].append(col_name)
                            parsed_schema['columns'].append({
                                'name': col_name,
                                'type': col_type,
                                'description': field.get('Description', '')
                            })
                            
                            # Categorize by type
                            if col_type in ['DATE', 'DATETIME', 'TIMESTAMP']:
                                parsed_schema['date_columns'].append(col_name)
                            elif col_type in ['INTEGER', 'INT64', 'FLOAT', 'FLOAT64', 'NUMERIC']:
                                parsed_schema['numeric_columns'].append(col_name)
                            elif col_type in ['STRING', 'TEXT']:
                                parsed_schema['string_columns'].append(col_name)
                    
                    logger.info(f"MCP schema: {len(parsed_schema['column_names'])} columns, {len(parsed_schema['date_columns'])} date columns")
                    
                    # Cache and return
                    self.schema_cache[cache_key] = parsed_schema
                    self._update_cache_timestamp(cache_key)
                    return parsed_schema
        
        except Exception as e:
            logger.warning(f"MCP table_info failed for {table}: {e}")
        
        # Method 2: Fallback to INFORMATION_SCHEMA via MCP
        try:
            logger.info(f"Trying INFORMATION_SCHEMA via MCP for {table}")
            schema_query = f"""
            SELECT column_name, data_type, is_nullable
            FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS`
            WHERE table_name = '{table}'
            ORDER BY ordinal_position
            LIMIT 50
            """
            
            schema_result = await bigquery_mcp.execute_sql(schema_query)
            
            if not schema_result.get("isError") and schema_result.get("content"):
                parsed_schema = {
                    'columns': [],
                    'column_names': [],
                    'date_columns': [],
                    'numeric_columns': [],
                    'string_columns': [],
                    'discovery_method': 'mcp_information_schema'
                }
                
                for item in schema_result["content"]:
                    if isinstance(item, dict) and "text" in item:
                        row_data = json.loads(item["text"])
                        col_name = row_data.get("column_name", "")
                        data_type = row_data.get("data_type", "").upper()
                        
                        if col_name:
                            parsed_schema['column_names'].append(col_name)
                            parsed_schema['columns'].append({
                                'name': col_name,
                                'type': data_type
                            })
                            
                            # Categorize by type
                            if data_type in ['DATE', 'DATETIME', 'TIMESTAMP']:
                                parsed_schema['date_columns'].append(col_name)
                            elif data_type in ['INTEGER', 'INT64', 'FLOAT', 'FLOAT64', 'NUMERIC']:
                                parsed_schema['numeric_columns'].append(col_name)
                            elif data_type in ['STRING', 'TEXT']:
                                parsed_schema['string_columns'].append(col_name)
                
                logger.info(f"INFORMATION_SCHEMA via MCP: {len(parsed_schema['column_names'])} columns")
                
                # Cache and return
                self.schema_cache[cache_key] = parsed_schema
                self._update_cache_timestamp(cache_key)
                return parsed_schema
        
        except Exception as e:
            logger.error(f"MCP INFORMATION_SCHEMA failed for {table}: {e}")
        
        # Method 3: Ultimate fallback - basic structure
        logger.warning(f"All MCP schema methods failed for {table}, using minimal structure")
        fallback_schema = {
            'columns': [],
            'column_names': [],
            'date_columns': [],
            'numeric_columns': [],
            'string_columns': [],
            'discovery_method': 'fallback_minimal'
        }
        
        return fallback_schema

    async def _generate_mcp_aware_sql(self, question: str, project: str, dataset: str, 
                                     table: str, schema: Dict, analysis: Dict) -> str:
        """Generate SQL using REAL column names discovered via MCP"""
        
        table_full_name = f"`{project}.{dataset}.{table}`"
        column_names = schema['column_names']
        date_columns = schema['date_columns']
        numeric_columns = schema['numeric_columns']
        days = analysis['days']
        
        logger.info(f"Generating MCP-aware SQL with {len(column_names)} real columns")
        
        # Find the best date column from REAL schema
        date_col = self._find_best_date_column(date_columns)
        
        # If no columns discovered, return basic query
        if not column_names:
            logger.warning("No columns discovered via MCP, using SELECT *")
            return f"""
            SELECT *
            FROM {table_full_name}
            LIMIT 15
            """
        
        # Platform-specific logic using REAL column names
        if 'shipstation' in table.lower():
            return self._generate_shipstation_sql_with_real_schema(
                table_full_name, schema, analysis, days
            )
        elif any(platform in table.lower() for platform in ['gads', 'google']):
            return self._generate_ads_sql_with_real_schema(
                table_full_name, schema, analysis, days, 'google'
            )
        elif any(platform in table.lower() for platform in ['msads', 'microsoft']):
            return self._generate_ads_sql_with_real_schema(
                table_full_name, schema, analysis, days, 'microsoft'
            )
        else:
            return self._generate_generic_sql_with_real_schema(
                table_full_name, schema, analysis, days
            )

    def _find_best_date_column(self, date_columns: List[str]) -> Optional[str]:
        """Find the best date column from real schema"""
        if not date_columns:
            return None
        
        # Prioritize common date column names
        preferred_names = ['date', 'created_date', 'modified_date', 'order_date', 'createdate']
        
        for preferred in preferred_names:
            for col in date_columns:
                if preferred.lower() in col.lower():
                    return col
        
        # Return first date column if no preferred match
        return date_columns[0]

    def _generate_shipstation_sql_with_real_schema(self, table_name: str, schema: Dict, 
                                                  analysis: Dict, days: int) -> str:
        """Generate ShipStation SQL using real column names"""
        
        column_names = schema['column_names']
        date_col = self._find_best_date_column(schema['date_columns'])
        
        # Look for ShipStation-specific columns in real schema
        store_cols = [col for col in column_names if 'store' in col.lower()]
        total_cols = [col for col in column_names if any(word in col.lower() for word in ['total', 'amount', 'value'])]
        location_cols = [col for col in column_names if any(word in col.lower() for word in ['state', 'city', 'ship', 'address'])]
        
        if analysis.get('is_geographical') and location_cols:
            # Geographical ShipStation query
            location_col = location_cols[0]
            return f"""
            SELECT 
                {location_col} as location,
                COUNT(*) as order_count
                {', SUM(' + total_cols[0] + ') as total_value' if total_cols else ''}
            FROM {table_name}
            {f'WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)' if date_col else ''}
            {f'AND {location_col} IS NOT NULL' if location_col else ''}
            GROUP BY {location_col}
            ORDER BY order_count DESC
            LIMIT 15
            """
        else:
            # Standard ShipStation query
            select_parts = []
            group_parts = []
            
            if date_col:
                select_parts.append(f"DATE({date_col}) as order_date")
                group_parts.append(f"DATE({date_col})")
            
            if store_cols:
                select_parts.append(store_cols[0])
                group_parts.append(store_cols[0])
            
            select_parts.append("COUNT(*) as order_count")
            
            if total_cols:
                select_parts.append(f"SUM({total_cols[0]}) as total_value")
            
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)" if date_col else ""
            group_clause = f"GROUP BY {', '.join(group_parts)}" if group_parts else ""
            order_clause = f"ORDER BY {'order_date DESC' if date_col else 'order_count DESC'}"
            
            return f"""
            SELECT {', '.join(select_parts)}
            FROM {table_name}
            {where_clause}
            {group_clause}
            {order_clause}
            LIMIT 15
            """

    def _generate_ads_sql_with_real_schema(self, table_name: str, schema: Dict, 
                                          analysis: Dict, days: int, platform: str) -> str:
        """Generate Ads SQL using real column names"""
        
        column_names = schema['column_names']
        date_col = self._find_best_date_column(schema['date_columns'])
        
        # Look for ads-specific columns
        campaign_cols = [col for col in column_names if 'campaign' in col.lower()]
        clicks_cols = [col for col in column_names if 'click' in col.lower()]
        cost_cols = [col for col in column_names if any(word in col.lower() for word in ['cost', 'spend'])]
        ctr_cols = [col for col in column_names if 'ctr' in col.lower()]
        
        select_parts = []
        
        if campaign_cols:
            select_parts.append(campaign_cols[0])
        
        if clicks_cols:
            select_parts.append(f"SUM(CAST({clicks_cols[0]} AS FLOAT64)) as total_clicks")
        
        if cost_cols:
            select_parts.append(f"SUM(CAST({cost_cols[0]} AS FLOAT64)) as total_cost")
        
        if ctr_cols:
            select_parts.append(f"AVG(CAST({ctr_cols[0]} AS FLOAT64)) as avg_ctr")
        
        if not select_parts:
            # Fallback if no specific columns found
            select_parts = ["*"]
        
        where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)" if date_col else ""
        group_clause = f"GROUP BY {campaign_cols[0]}" if campaign_cols and len(select_parts) > 1 else ""
        order_clause = f"ORDER BY {'total_cost DESC' if cost_cols else 'total_clicks DESC'}" if group_clause else f"ORDER BY {date_col} DESC" if date_col else ""
        
        return f"""
        SELECT {', '.join(select_parts)}
        FROM {table_name}
        {where_clause}
        {group_clause}
        {order_clause}
        LIMIT 15
        """

    def _generate_generic_sql_with_real_schema(self, table_name: str, schema: Dict, 
                                              analysis: Dict, days: int) -> str:
        """Generate generic SQL using real schema"""
        
        column_names = schema['column_names']
        date_col = self._find_best_date_column(schema['date_columns'])
        
        if len(column_names) <= 10:
            select_clause = "*"
        else:
            # Select first 10 columns
            select_clause = ", ".join(column_names[:10])
        
        where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)" if date_col else ""
        order_clause = f"ORDER BY {date_col} DESC" if date_col else ""
        
        return f"""
        SELECT {select_clause}
        FROM {table_name}
        {where_clause}
        {order_clause}
        LIMIT 15
        """

    def _extract_time_range(self, question: str) -> int:
        """Extract time range from question"""
        if 'last 2 months' in question or '2 months' in question:
            return 60
        elif 'last 3 months' in question or '3 months' in question:
            return 90
        elif 'last week' in question or '7 days' in question:
            return 7
        elif 'last month' in question or '30 days' in question:
            return 30
        elif '14 days' in question or 'two weeks' in question:
            return 14
        else:
            return 28  # default

    def _extract_names_from_mcp_result(self, mcp_result: Dict) -> List[str]:
        """Extract names from MCP result"""
        names = []
        
        if mcp_result and 'content' in mcp_result:
            for item in mcp_result['content']:
                if isinstance(item, str):
                    cleaned = item.strip().strip('"').strip("'")
                    if cleaned:
                        names.append(cleaned)
                elif isinstance(item, dict) and 'text' in item:
                    cleaned = item['text'].strip().strip('"').strip("'")
                    if cleaned:
                        names.append(cleaned)
        
        return names

# Main MCP-powered function
async def mcp_powered_bigquery_intelligence(question: str) -> Tuple[str, Tuple[str, str, str]]:
    """
    MAIN MCP-POWERED FUNCTION - Uses MCP for Everything
    
    MCP Usage:
    1. MCP discovers all tables (no hardcoding)
    2. MCP gets real schemas (no assumptions)
    3. SQL generated using actual column names
    4. No hardcoded column name assumptions
    
    Expected: Slower than hardcoded templates but always accurate
    """
    
    try:
        mcp_intelligence = MCPPoweredIntelligence()
        return await mcp_intelligence.intelligent_table_selection(question)
    except Exception as e:
        logger.error(f"MCP-powered intelligence failed: {e}")
        # Basic fallback
        project = os.getenv("GOOGLE_CLOUD_PROJECT", "data-tables-for-zoho")
        dataset = "Analytics_Tables"
        table = "consolidated_master"
        
        sql_query = f"""
        SELECT *
        FROM `{project}.new_data_tables.{table}`
        LIMIT 15
        """
        
        return sql_query, (project, "new_data_tables", table)