# api/bigquery_connector.py - Clean Schema-Aware Connector with Dynamic UNION
"""
Clean BigQuery Data Connector with Dynamic Multi-Platform Comparison
- Uses existing bigquery_mcp for all MCP communication
- Rule-based semantic analysis (no AI needed for table selection)
- Lazy schema loading (only fetch what's needed)
- Column validation before SQL generation
- Dynamic UNION queries without hardcoding
- Honest error handling (no hallucination)
"""

import os
import logging
import json
import re
from datetime import datetime, timedelta
from typing import Dict, Any, List, Tuple, Optional
import asyncio

from .bigquery_mcp import bigquery_mcp

logger = logging.getLogger(__name__)


class BigQueryConnector:
    """
    Clean connector with:
    1. Efficient table discovery (cached)
    2. Rule-based semantic matching (no AI)
    3. Lazy schema loading (only selected table)
    4. Column-aware SQL generation
    5. Dynamic UNION for multi-platform comparison
    6. Honest result handling
    """
    
    def __init__(self):
        self.mcp = bigquery_mcp  # Use global MCP instance
        
        # Caching
        self.table_list_cache = None
        self.table_list_timestamp = None
        self.schema_cache = {}
        self.cache_ttl = timedelta(minutes=30)
    
    async def query(self, question: str) -> Dict[str, Any]:
        """
        Main query interface with UNION support
        Returns: {
            'sql': str,
            'table': tuple or list,
            'result': dict,
            'metadata': dict
        }
        """
        start_time = datetime.now()
        
        try:
            # Step 1: Get available tables (cached)
            logger.info("Step 1: Discovering tables...")
            tables = await self._get_available_tables()
            
            # Step 2: Analyze question
            logger.info("Step 2: Analyzing question...")
            analysis = self._analyze_question(question)
            
            # Step 3: Check if this needs UNION query
            if analysis['needs_union'] and len(analysis['platforms']) > 1:
                logger.info(f"Multi-platform comparison detected: {analysis['platforms']}")
                
                try:
                    # Generate dynamic UNION query
                    sql, tables_used = await self._generate_dynamic_union_sql(analysis, tables)
                    
                    # Execute query
                    logger.info("Executing UNION query...")
                    result = await self.mcp.execute_sql(sql)
                    
                    execution_time = (datetime.now() - start_time).total_seconds()
                    
                    return {
                        'sql': sql,
                        'table': tables_used,  # Multiple tables
                        'result': result,
                        'analysis': analysis,
                        'query_type': 'union_comparison',
                        'metadata': {
                            'execution_time': execution_time,
                            'timestamp': datetime.now().isoformat(),
                            'platforms_compared': analysis['platforms'],
                            'tables_count': len(tables_used)
                        }
                    }
                except Exception as union_error:
                    logger.error(f"UNION query failed: {union_error}")
                    logger.info("Falling back to single table query")
                    # Continue to single table flow
            
            # Single table flow
            selected_table = self._select_best_table(analysis, tables)
            
            if not selected_table:
                return {
                    'error': 'No suitable table found',
                    'analysis': analysis,
                    'available_tables': list(tables.keys())
                }
            
            project, dataset, table = selected_table
            logger.info(f"Selected: {project}.{dataset}.{table}")
            
            # Step 4: Get schema for selected table only
            logger.info("Step 4: Fetching schema...")
            schema = await self._get_table_schema(project, dataset, table)
            
            if not schema['columns']:
                return {
                    'error': f'Could not retrieve schema for {table}',
                    'table': selected_table
                }
            
            # Step 5: Generate validated SQL
            logger.info("Step 5: Generating SQL...")
            sql = self._generate_sql(question, analysis, selected_table, schema)
            
            # Step 6: Execute query
            logger.info("Step 6: Executing query...")
            result = await self.mcp.execute_sql(sql)
            
            execution_time = (datetime.now() - start_time).total_seconds()
            
            return {
                'sql': sql,
                'table': selected_table,
                'result': result,
                'schema': schema,
                'analysis': analysis,
                'query_type': 'single_table',
                'metadata': {
                    'execution_time': execution_time,
                    'timestamp': datetime.now().isoformat()
                }
            }
            
        except Exception as e:
            logger.error(f"Query failed: {e}", exc_info=True)
            execution_time = (datetime.now() - start_time).total_seconds()
            
            return {
                'error': str(e),
                'metadata': {
                    'execution_time': execution_time,
                    'timestamp': datetime.now().isoformat()
                }
            }
    
    async def _generate_dynamic_union_sql(self, analysis: Dict, available_tables: Dict) -> Tuple[str, List[Tuple[str, str, str]]]:
        """
        Generate UNION query dynamically without hardcoding
        Discovers appropriate tables and columns for each platform
        """
        platforms = analysis['platforms']
        days = analysis['days']
        
        # Detect granularity from question
        granularity = self._detect_granularity(analysis['original_question'])
        logger.info(f"Detected granularity: {granularity}")
        
        # Find appropriate tables for each platform at this granularity
        platform_tables = {}
        
        for platform in platforms:
            matching_tables = self._find_platform_tables(platform, granularity, available_tables)
            if matching_tables:
                # Pick best match (first one)
                platform_tables[platform] = matching_tables[0]
                logger.info(f"{platform} -> {matching_tables[0][2]}")
        
        if len(platform_tables) < 2:
            raise Exception(f"Need at least 2 platform tables for comparison. Found: {len(platform_tables)}")
        
        # Get schemas for all selected tables
        logger.info("Fetching schemas for comparison tables...")
        table_schemas = {}
        for platform, (project, dataset, table) in platform_tables.items():
            schema = await self._get_table_schema(project, dataset, table)
            table_schemas[platform] = schema
        
        # Find common columns across all tables
        common_columns = self._find_common_columns(table_schemas, analysis)
        
        if not common_columns:
            raise Exception("No common columns found for comparison")
        
        logger.info(f"Common columns mapped: {common_columns}")
        
        # Generate UNION query with dynamic column mapping
        union_parts = []
        tables_used = []
        
        for platform, (project, dataset, table) in platform_tables.items():
            schema = table_schemas[platform]
            table_full = f"`{project}.{dataset}.{table}`"
            tables_used.append((project, dataset, table))
            
            # Build SELECT with mapped columns
            platform_name = platform.replace('_', ' ').title()
            select_parts = [f"'{platform_name}' as platform"]
            
            # Add granularity identifier if not account level
            if granularity != 'account':
                # Find name column based on granularity
                name_col = self._find_name_column(schema, granularity)
                if name_col:
                    select_parts.append(f"{name_col} as name")
            
            for common_col, actual_col in common_columns[platform].items():
                if common_col == 'cost':
                    select_parts.append(f"SUM(CAST({actual_col} AS FLOAT64)) as total_cost")
                elif common_col == 'revenue':
                    select_parts.append(f"SUM(CAST({actual_col} AS FLOAT64)) as total_revenue")
                elif common_col == 'impressions':
                    select_parts.append(f"SUM(CAST({actual_col} AS INT64)) as total_impressions")
                elif common_col == 'clicks':
                    select_parts.append(f"SUM(CAST({actual_col} AS INT64)) as total_clicks")
            
            # Add ROAS calculation if we have cost and revenue
            if 'cost' in common_columns[platform] and 'revenue' in common_columns[platform]:
                cost_col = common_columns[platform]['cost']
                revenue_col = common_columns[platform]['revenue']
                select_parts.append(f"SAFE_DIVIDE(SUM(CAST({revenue_col} AS FLOAT64)), SUM(CAST({cost_col} AS FLOAT64))) as roas")
            
            # Find date column
            date_col = self._find_best_date_column(schema['date_columns'])
            
            where_clause = ""
            if date_col:
                where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)"
            
            group_by = ""
            if granularity != 'account':
                name_col = self._find_name_column(schema, granularity)
                if name_col:
                    group_by = f"GROUP BY {name_col}"
            
            union_parts.append(f"""
        SELECT {', '.join(select_parts)}
        FROM {table_full}
        {where_clause}
        {group_by}
        """.strip())
        
        sql = "\nUNION ALL\n".join(union_parts)
        sql += "\nORDER BY roas DESC NULLS LAST"
        
        return sql, tables_used
    
    def _detect_granularity(self, question: str) -> str:
        """Detect what level of data the user wants"""
        q_lower = question.lower()
        
        # Check for specific granularity mentions
        if any(word in q_lower for word in ['campaign', 'campaigns', 'campaign level', 'by campaign']):
            return 'campaign'
        elif any(word in q_lower for word in ['keyword', 'keywords', 'search term', 'search terms', 'keyword level']):
            return 'keyword'
        elif any(word in q_lower for word in ['ad group', 'adgroup', 'ad set', 'adset', 'adgroup level']):
            return 'adgroup'
        elif any(word in q_lower for word in ['ad level', 'ad performance', 'individual ads']):
            return 'ad'
        elif any(word in q_lower for word in ['account', 'account level', 'overall', 'total']):
            return 'account'
        
        # Default to account level for comparisons
        return 'account'
    
    def _find_platform_tables(self, platform: str, granularity: str, available_tables: Dict) -> List[Tuple[str, str, str]]:
        """Find tables matching platform and granularity dynamically"""
        
        platform_prefixes = {
            'google_ads': ['gads_'],
            'microsoft_ads': ['msads_'],
            'facebook_ads': ['facebook_ads_'],
            'amazon_ads': ['amazon_ads_']
        }
        
        prefixes = platform_prefixes.get(platform, [])
        if not prefixes:
            return []
        
        matching = []
        
        # Granularity keywords
        granularity_keywords = {
            'account': ['account'],
            'campaign': ['campaign'],
            'keyword': ['keyword'],
            'adgroup': ['adgroup', 'ad_group', 'adset', 'ad_set'],
            'ad': ['ad_performance', 'ad_analytics']
        }
        
        keywords = granularity_keywords.get(granularity, ['account'])
        
        for table_name, table_path in available_tables.items():
            table_lower = table_name.lower()
            
            # Must match platform prefix
            if not any(table_lower.startswith(prefix) for prefix in prefixes):
                continue
            
            # Must match granularity
            if any(kw in table_lower for kw in keywords):
                # Prefer daily tables
                score = 10 if 'daily' in table_lower else 5
                matching.append((score, table_path))
        
        # Sort by score (prefer daily tables)
        matching.sort(reverse=True, key=lambda x: x[0])
        
        return [table_path for score, table_path in matching]
    
    def _find_common_columns(self, table_schemas: Dict, analysis: Dict) -> Dict[str, Dict[str, str]]:
        """
        Find common semantic columns across tables dynamically
        Returns mapping: {platform: {semantic_name: actual_column_name}}
        """
        
        # What we're looking for semantically
        semantic_columns = {}
        
        if 'roas' in analysis['intents'] or 'comparison' in analysis['intents']:
            semantic_columns['cost'] = ['cost', 'spend', 'cost_dollars']
            semantic_columns['revenue'] = ['revenue', 'conversion_value', 'sales', 'attributed_sales']
        
        # Always try to get impressions and clicks for ad platforms
        semantic_columns['impressions'] = ['impressions', 'impression']
        semantic_columns['clicks'] = ['clicks', 'click']
        
        # Find actual columns for each platform
        column_mapping = {}
        
        for platform, schema in table_schemas.items():
            platform_mapping = {}
            
            for semantic_name, possible_names in semantic_columns.items():
                # Look in numeric columns
                for col in schema['numeric_columns']:
                    col_lower = col.lower()
                    if any(poss in col_lower for poss in possible_names):
                        platform_mapping[semantic_name] = col
                        break
                
                # Also check all columns for non-numeric matches
                if semantic_name not in platform_mapping:
                    for col in schema['all_column_names']:
                        col_lower = col.lower()
                        if any(poss in col_lower for poss in possible_names):
                            platform_mapping[semantic_name] = col
                            break
            
            column_mapping[platform] = platform_mapping
        
        # Verify we have at least cost and revenue for ROAS
        if 'roas' in analysis['intents']:
            for platform, mapping in column_mapping.items():
                if 'cost' not in mapping or 'revenue' not in mapping:
                    logger.warning(f"{platform} missing cost/revenue columns")
        
        return column_mapping
    
    def _find_name_column(self, schema: Dict, granularity: str) -> Optional[str]:
        """Find the name column for a given granularity"""
        
        name_patterns = {
            'campaign': ['campaign_name', 'campaignname', 'campaign'],
            'keyword': ['keyword', 'keyword_text', 'search_term','query'],
            'adgroup': ['adgroup_name', 'adgroupname', 'adset_name', 'ad_group_name'],
            'ad': ['ad_name', 'adname', 'ad_id']
        }
        
        patterns = name_patterns.get(granularity, [])
        
        for col in schema['all_column_names']:
            col_lower = col.lower()
            if any(pattern in col_lower for pattern in patterns):
                return col
        
        return None
    
    async def _get_available_tables(self) -> Dict[str, Tuple[str, str, str]]:
        """
        Get all available tables with caching
        Returns: {'table_name': (project, dataset, table)}
        """
        # Check cache
        if (self.table_list_cache is not None and 
            self.table_list_timestamp is not None and
            datetime.now() - self.table_list_timestamp < self.cache_ttl):
            logger.info(f"Using cached table list ({len(self.table_list_cache)} tables)")
            return self.table_list_cache
        
        logger.info("Discovering tables via MCP...")
        tables = {}
        
        project = os.getenv("GOOGLE_CLOUD_PROJECT", "data-tables-for-zoho")
        
        try:
            # Get datasets
            datasets_result = await self.mcp.list_dataset_ids(project)
            datasets = self._extract_strings(datasets_result)
            
            logger.info(f"Found {len(datasets)} datasets")
            
            # Get tables in each dataset
            for dataset in datasets:
                tables_result = await self.mcp.list_table_ids(dataset, project)
                table_names = self._extract_strings(tables_result)
                
                for table_name in table_names:
                    # Store with full path
                    tables[table_name] = (project, dataset, table_name)
            
            logger.info(f"Discovered {len(tables)} total tables")
            
            # Update cache
            self.table_list_cache = tables
            self.table_list_timestamp = datetime.now()
            
            return tables
            
        except Exception as e:
            logger.error(f"Table discovery failed: {e}")
            return {}
    
    def _analyze_question(self, question: str) -> Dict[str, Any]:
        """
        Rule-based question analysis - FIXED for better platform detection
        """
        q_lower = question.lower()
        
        # Platform detection - IMPROVED
        platforms = []
        
        # ShipStation
        if any(word in q_lower for word in ['shipstation', 'ship station', 'shipping', 'orders shipped', 'fulfillment']):
            platforms.append('shipstation')
        
        # Google Ads
        if any(word in q_lower for word in ['google ads', 'gads', 'adwords', 'google advertising']):
            platforms.append('google_ads')
        
        # Microsoft Ads
        if any(word in q_lower for word in ['microsoft ads', 'bing ads', 'msads', 'ms ads', 'microsoft advertising']):
            platforms.append('microsoft_ads')
        
        # Facebook/Meta Ads - FIXED: added 'facebook' alone
        if any(word in q_lower for word in ['facebook ads', 'fb ads', 'meta ads', 'instagram ads', 'facebook advertising', 'facebook']):
            platforms.append('facebook_ads')
        
        # Amazon Ads
        if any(word in q_lower for word in ['amazon ads', 'amazon advertising', 'sponsored products', 'amazon seller', 'amazon']):
            platforms.append('amazon_ads')
        
        # Google Analytics / GA4
        if any(word in q_lower for word in ['google analytics', 'ga4', 'analytics', 'website traffic', 'sessions', 'pageviews']):
            platforms.append('google_analytics')
        
        # Google Search Console
        if any(word in q_lower for word in ['search console', 'gsc', 'organic search', 'search queries']):
            platforms.append('google_search_console')
        
        # Zoho CRM
        if any(word in q_lower for word in ['zoho', 'crm', 'sales pipeline']):
            platforms.append('zoho_crm')
        
        # Data intent detection
        intents = []
        if any(word in q_lower for word in ['roas', 'return on ad spend', 'acos']):
            intents.append('roas')
        if any(word in q_lower for word in ['state', 'states', 'location', 'city', 'where', 'geographic']):
            intents.append('geographic')
        if any(word in q_lower for word in ['compare', 'comparison', 'vs', 'versus']):
            intents.append('comparison')
        if any(word in q_lower for word in ['recent', 'latest', 'last']):
            intents.append('recent')
        if any(word in q_lower for word in ['performance', 'metrics', 'stats']):
            intents.append('performance')
        
        # Time range extraction
        days = self._extract_time_range(q_lower)
        
        # Multi-platform detection - FIXED: only needs_union if actually multiple platforms
        needs_union = len(platforms) > 1 or ('comparison' in intents and len(platforms) > 1)
        
        return {
            'platforms': platforms,
            'intents': intents,
            'days': days,
            'needs_union': needs_union,
            'original_question': question
        }

    
    def _select_best_table(self, analysis: Dict, available_tables: Dict) -> Optional[Tuple[str, str, str]]:
        """
        Select best table using rule-based scoring
        No AI needed - uses platform patterns and table name matching
        """
        # For multi-platform queries, prefer consolidated table
        if analysis['needs_union'] and len(analysis['platforms']) > 1:
            # Check if consolidated table exists
            if 'ads_campaign_performance_daily' in available_tables:
                logger.info("Multi-platform query - using consolidated table")
                return available_tables['ads_campaign_performance_daily']
            else:
                logger.info("Multi-platform query detected but no consolidated table - using first platform")
                if analysis['platforms']:
                    analysis['platforms'] = [analysis['platforms'][0]]
        
        # Score each table
        scored_tables = []
        
        for table_name, table_path in available_tables.items():
            score = self._score_table(table_name, analysis)
            
            if score > 0:
                scored_tables.append((score, table_path, table_name))
        
        if not scored_tables:
            logger.warning("No tables matched the query")
            return None
        
        # Sort by score (highest first)
        scored_tables.sort(reverse=True)
        
        # Log top candidates
        logger.info("Top table candidates:")
        for score, table_path, table_name in scored_tables[:3]:
            logger.info(f"  {table_name}: {score} points")
        
        # Return best match
        return scored_tables[0][1]  # Return (project, dataset, table)
    
    def _score_table(self, table_name: str, analysis: Dict) -> float:
        """
        Score table relevance - CORRECTED for actual table patterns
        """
        score = 0.0
        table_lower = table_name.lower()
        
        # Platform matching - CORRECTED patterns
        platform_patterns = {
            'shipstation': {
                'strong': ['shipstation_orders', 'shipstation_shipments'],
                'medium': ['shipstation'],
                'exclude': ['gads', 'msads', 'facebook', 'amazon', 'ga4']
            },
            'google_ads': {
                'strong': ['gads_daily_campaign', 'gads_daily_keyword'],
                'medium': ['gads_'],
                'exclude': ['msads', 'facebook', 'amazon', 'ga4', 'gsc']
            },
            'microsoft_ads': {
                'strong': ['msads_daily_campaign', 'msads_daily_keyword'],
                'medium': ['msads_'],
                'exclude': ['gads', 'facebook', 'amazon', 'ga4']
            },
            'facebook_ads': {
                'strong': ['facebook_ads_daily_campaign', 'facebook_ads_daily_account'],
                'medium': ['facebook_ads_'],
                'exclude': ['gads', 'msads', 'amazon', 'ga4']
            },
            'amazon_ads': {
                'strong': ['amazon_ads_daily_campaign', 'amazon_seller_partner_orders'],
                'medium': ['amazon_ads_', 'amazon_seller'],
                'exclude': ['gads', 'msads', 'facebook', 'ga4']
            },
            'google_analytics': {
                'strong': ['ga4_traffic_performance', 'ga4_item_performance', 'consolidated_master'],
                'medium': ['ga4_'],
                'exclude': ['gads', 'msads', 'facebook', 'amazon_ads', 'gsc']
            },
            'google_search_console': {
                'strong': ['gsc_keyword'],
                'medium': ['gsc_'],
                'exclude': ['gads', 'ga4']
            },
            'zoho_crm': {
                'strong': ['zohocrm_'],
                'medium': ['zoho'],
                'exclude': ['gads', 'msads', 'facebook', 'amazon']
            }
        }
        
        for platform in analysis['platforms']:
            if platform in platform_patterns:
                patterns = platform_patterns[platform]
                
                # Strong match
                if any(p in table_lower for p in patterns['strong']):
                    score += 100
                
                # Medium match
                elif any(p in table_lower for p in patterns['medium']):
                    score += 50
                
                # Exclusion penalty
                if any(p in table_lower for p in patterns['exclude']):
                    score -= 80
        
        # Special handling for multi-platform queries
        if analysis['needs_union']:
            # Prefer consolidated table for comparisons
            if 'ads_campaign_performance_daily' in table_lower:
                score += 75
        
        # Intent-based scoring
        if 'geographic' in analysis['intents']:
            if 'order' in table_lower or 'shipment' in table_lower:
                score += 20
            if 'geographic' in table_lower:
                score += 30
        
        if 'roas' in analysis['intents']:
            if 'campaign' in table_lower or 'performance' in table_lower:
                score += 20
        
        # Prefer daily tables
        if 'daily' in table_lower:
            score += 10
        
        return score
    
    async def _get_table_schema(self, project: str, dataset: str, table: str) -> Dict[str, Any]:
        """
        Get schema for a specific table (lazy loading)
        Uses MCP get_table_info
        """
        cache_key = f"{project}.{dataset}.{table}"
        
        # Check cache
        if cache_key in self.schema_cache:
            logger.info(f"Using cached schema for {table}")
            return self.schema_cache[cache_key]
        
        logger.info(f"Fetching schema for {table} via MCP...")
        
        try:
            result = await self.mcp.get_table_info(dataset, table, project)
            
            if not result or 'content' not in result or not result['content']:
                raise Exception("Empty schema response")
            
            # Parse schema from MCP response
            schema_text = result['content'][0].get('text', '')
            if not schema_text:
                raise Exception("No schema text in response")
            
            schema_data = json.loads(schema_text)
            
            # Extract and categorize columns
            schema = {
                'columns': [],
                'date_columns': [],
                'numeric_columns': [],
                'string_columns': [],
                'geographic_columns': [],
                'all_column_names': []
            }
            
            for field in schema_data.get('Schema', []):
                col_name = field.get('Name', '')
                col_type = field.get('Type', '').upper()
                
                if not col_name:
                    continue
                
                schema['all_column_names'].append(col_name)
                schema['columns'].append({
                    'name': col_name,
                    'type': col_type,
                    'description': field.get('Description', '')
                })
                
                # Categorize by type
                if col_type in ['DATE', 'DATETIME', 'TIMESTAMP']:
                    schema['date_columns'].append(col_name)
                elif col_type in ['INTEGER', 'INT64', 'FLOAT', 'FLOAT64', 'NUMERIC', 'BIGNUMERIC']:
                    schema['numeric_columns'].append(col_name)
                elif col_type in ['STRING', 'TEXT']:
                    schema['string_columns'].append(col_name)
                    
                    # Check for geographic columns
                    col_lower = col_name.lower()
                    if any(geo in col_lower for geo in ['state', 'city', 'country', 'region', 'location', 'zip', 'province']):
                        schema['geographic_columns'].append(col_name)
            
            logger.info(f"Schema loaded: {len(schema['columns'])} columns, {len(schema['geographic_columns'])} geographic")
            
            # Cache it
            self.schema_cache[cache_key] = schema
            
            return schema
            
        except Exception as e:
            logger.error(f"Schema fetch failed for {table}: {e}")
            return {
                'columns': [],
                'date_columns': [],
                'numeric_columns': [],
                'string_columns': [],
                'geographic_columns': [],
                'all_column_names': []
            }
    
    def _generate_sql(self, question: str, analysis: Dict, table_info: Tuple[str, str, str], 
                     schema: Dict) -> str:
        """
        Generate validated SQL using schema information
        Template-based with column validation
        """
        project, dataset, table = table_info
        table_full = f"`{project}.{dataset}.{table}`"
        
        # Find date column for filtering
        date_col = self._find_best_date_column(schema['date_columns'])
        
        # Build query based on platform and intent
        if 'shipstation' in analysis['platforms']:
            return self._generate_shipstation_sql(table_full, schema, analysis, date_col)
        
        elif any(p in analysis['platforms'] for p in ['google_ads', 'microsoft_ads', 'facebook_ads']):
            return self._generate_ads_sql(table_full, schema, analysis, date_col)
        
        elif 'amazon_ads' in analysis['platforms']:
            return self._generate_amazon_ads_sql(table_full, schema, analysis, date_col)
        
        elif 'google_analytics' in analysis['platforms']:
            return self._generate_ga4_sql(table_full, schema, analysis, date_col)
        
        else:
            # Generic query
            return self._generate_generic_sql(table_full, schema, analysis, date_col)
    
    def _generate_shipstation_sql(self, table: str, schema: Dict, analysis: Dict, date_col: Optional[str]) -> str:
        """Generate ShipStation-specific SQL with column validation"""
        
        # Geographic query - FIXED
        if 'geographic' in analysis['intents']:
            # Find state column
            state_col = None
            
            # Look for ship_to state columns first
            for col in schema['geographic_columns']:
                col_lower = col.lower()
                if 'state' in col_lower and ('ship' in col_lower or 'to' in col_lower):
                    state_col = col
                    break
            
            # Fallback to any state column
            if not state_col:
                for col in schema['geographic_columns']:
                    if 'state' in col.lower():
                        state_col = col
                        break
            
            # Last resort: check all string columns
            if not state_col:
                for col in schema['string_columns']:
                    if 'state' in col.lower():
                        state_col = col
                        break
            
            if state_col:
                where_clause = ""
                if date_col:
                    where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)\n  AND {state_col} IS NOT NULL AND {state_col} != ''"
                else:
                    where_clause = f"WHERE {state_col} IS NOT NULL AND {state_col} != ''"
                
                return f"""
SELECT 
    {state_col} as state,
    COUNT(*) as order_count
FROM {table}
{where_clause}
GROUP BY {state_col}
ORDER BY order_count DESC
LIMIT 15
                """.strip()
            else:
                logger.warning(f"No state column found in {table}")
        
        # Standard order query
        select_cols = []
        if date_col:
            select_cols.append(f"DATE({date_col}) as order_date")
        select_cols.append("COUNT(*) as order_count")
        
        # Add value if available
        value_cols = [col for col in schema['numeric_columns'] if any(word in col.lower() for word in ['total', 'amount', 'value'])]
        if value_cols:
            select_cols.append(f"SUM({value_cols[0]}) as total_value")
        
        where_clause = ""
        if date_col:
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
        
        group_clause = ""
        if date_col:
            group_clause = f"GROUP BY DATE({date_col})\nORDER BY order_date DESC"
        
        return f"""
SELECT 
    {', '.join(select_cols)}
FROM {table}
{where_clause}
{group_clause}
LIMIT 15
        """.strip()
    
    def _generate_ads_sql(self, table: str, schema: Dict, analysis: Dict, date_col: Optional[str]) -> str:
        """Generate Ads platform SQL with ROAS calculation and GROUP BY for top queries"""
        
        # Find cost and conversion value columns
        cost_col = None
        conv_value_col = None
        revenue_col = None
        
        for col in schema['numeric_columns']:
            col_lower = col.lower()
            if not cost_col and ('cost' in col_lower or 'spend' in col_lower):
                cost_col = col
            if not conv_value_col and 'conversion' in col_lower and 'value' in col_lower:
                conv_value_col = col
            if not revenue_col and 'revenue' in col_lower:
                revenue_col = col
        
        # Use revenue as fallback for conversion value
        if not conv_value_col and revenue_col:
            conv_value_col = revenue_col
        
        # Check if this is a "top X" query
        q_lower = analysis['original_question'].lower()
        is_top_query = any(word in q_lower for word in ['top', 'best', 'highest', 'worst', 'lowest', 'by roas', 'by performance', 'by cost'])
        
        # ROAS query with optional grouping
        if 'roas' in analysis['intents'] and cost_col and conv_value_col:
            where_clause = ""
            if date_col:
                where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
            
            # Find grouping column based on granularity if this is a top query
            group_col = None
            if is_top_query:
                granularity = self._detect_granularity(analysis['original_question'])
                group_col = self._find_name_column(schema, granularity)
            
            if group_col:
                # Grouped query for top X
                return f"""
    SELECT 
        {group_col} as name,
        SUM(CAST({cost_col} AS FLOAT64)) as total_cost,
        SUM(CAST({conv_value_col} AS FLOAT64)) as total_revenue,
        SAFE_DIVIDE(
            SUM(CAST({conv_value_col} AS FLOAT64)), 
            SUM(CAST({cost_col} AS FLOAT64))
        ) as roas
    FROM {table}
    {where_clause}
    GROUP BY {group_col}
    HAVING SUM(CAST({cost_col} AS FLOAT64)) > 0
    ORDER BY roas DESC NULLS LAST
    LIMIT 15
                """.strip()
            else:
                # Aggregated query (no grouping)
                return f"""
    SELECT 
        SUM(CAST({cost_col} AS FLOAT64)) as total_cost,
        SUM(CAST({conv_value_col} AS FLOAT64)) as total_revenue,
        SAFE_DIVIDE(
            SUM(CAST({conv_value_col} AS FLOAT64)), 
            SUM(CAST({cost_col} AS FLOAT64))
        ) as roas
    FROM {table}
    {where_clause}
                """.strip()
        
        # Performance query (existing code)
        select_cols = []
        if date_col:
            select_cols.append(f"DATE({date_col}) as date")
        
        # Add key metrics (limit to avoid too many columns)
        for col in schema['numeric_columns'][:5]:
            select_cols.append(f"SUM({col}) as total_{col}")
        
        where_clause = ""
        if date_col:
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
        
        group_clause = ""
        if date_col:
            group_clause = f"GROUP BY DATE({date_col})\nORDER BY date DESC"
        
        return f"""
    SELECT 
        {', '.join(select_cols)}
    FROM {table}
    {where_clause}
    {group_clause}
    LIMIT 15
        """.strip()
        
    def _generate_amazon_ads_sql(self, table: str, schema: Dict, analysis: Dict, date_col: Optional[str]) -> str:
        """Generate Amazon Ads SQL"""
        
        # Find relevant columns
        cost_col = None
        sales_col = None
        impressions_col = None
        clicks_col = None
        
        for col in schema['numeric_columns']:
            col_lower = col.lower()
            if not cost_col and ('cost' in col_lower or 'spend' in col_lower):
                cost_col = col
            if not sales_col and ('sales' in col_lower or 'attributed_sales' in col_lower or 'revenue' in col_lower):
                sales_col = col
            if not impressions_col and 'impression' in col_lower:
                impressions_col = col
            if not clicks_col and ('click' in col_lower and 'rate' not in col_lower):
                clicks_col = col
        
        # ACOS/ROAS query
        if 'roas' in analysis['intents'] and cost_col and sales_col:
            where_clause = ""
            if date_col:
                where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
            
            return f"""
SELECT 
    SUM(CAST({cost_col} AS FLOAT64)) as total_spend,
    SUM(CAST({sales_col} AS FLOAT64)) as total_sales,
    SAFE_DIVIDE(
        SUM(CAST({sales_col} AS FLOAT64)), 
        SUM(CAST({cost_col} AS FLOAT64))
    ) as roas,
    SAFE_DIVIDE(
        SUM(CAST({cost_col} AS FLOAT64)),
        SUM(CAST({sales_col} AS FLOAT64))
    ) * 100 as acos_percent
FROM {table}
{where_clause}
            """.strip()
        
        # Performance query
        select_cols = []
        if date_col:
            select_cols.append(f"DATE({date_col}) as date")
        
        if cost_col:
            select_cols.append(f"SUM({cost_col}) as total_spend")
        if sales_col:
            select_cols.append(f"SUM({sales_col}) as total_sales")
        if impressions_col:
            select_cols.append(f"SUM({impressions_col}) as total_impressions")
        if clicks_col:
            select_cols.append(f"SUM({clicks_col}) as total_clicks")
        
        if not select_cols or len(select_cols) == 1:  # Only date or nothing
            select_cols = ["*"]
        
        where_clause = ""
        if date_col:
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
        
        group_clause = ""
        if date_col and select_cols[0] != "*":
            group_clause = f"GROUP BY DATE({date_col})\nORDER BY date DESC"
        
        return f"""
SELECT 
    {', '.join(select_cols)}
FROM {table}
{where_clause}
{group_clause}
LIMIT 15
        """.strip()
    
    def _generate_ga4_sql(self, table: str, schema: Dict, analysis: Dict, date_col: Optional[str]) -> str:
        """Generate Google Analytics (GA4) SQL"""
        
        # Find GA4-specific columns
        users_col = None
        sessions_col = None
        pageviews_col = None
        conversions_col = None
        revenue_col = None
        
        for col in schema['all_column_names']:
            col_lower = col.lower()
            if not users_col and 'user' in col_lower and 'new' not in col_lower:
                users_col = col
            if not sessions_col and 'session' in col_lower and 'duration' not in col_lower:
                sessions_col = col
            if not pageviews_col and ('pageview' in col_lower or 'page_view' in col_lower):
                pageviews_col = col
            if not conversions_col and ('conversion' in col_lower or 'transaction' in col_lower):
                conversions_col = col
            if not revenue_col and 'revenue' in col_lower:
                revenue_col = col
        
        # Build select clause
        select_cols = []
        if date_col:
            select_cols.append(f"DATE({date_col}) as date")
        
        if users_col:
            select_cols.append(f"SUM({users_col}) as total_users")
        if sessions_col:
            select_cols.append(f"SUM({sessions_col}) as total_sessions")
        if pageviews_col:
            select_cols.append(f"SUM({pageviews_col}) as total_pageviews")
        if conversions_col:
            select_cols.append(f"SUM({conversions_col}) as total_conversions")
        if revenue_col:
            select_cols.append(f"SUM({revenue_col}) as total_revenue")
        
        # If no specific columns found, use first 10
        if len(select_cols) <= 1:  # Only date or nothing
            select_cols = schema['all_column_names'][:10]
        
        where_clause = ""
        if date_col:
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
        
        group_clause = ""
        if date_col and len(select_cols) > 1:
            group_clause = f"GROUP BY DATE({date_col})\nORDER BY date DESC"
        
        return f"""
SELECT 
    {', '.join(select_cols)}
FROM {table}
{where_clause}
{group_clause}
LIMIT 15
        """.strip()
    
    def _generate_generic_sql(self, table: str, schema: Dict, analysis: Dict, date_col: Optional[str]) -> str:
        """Generate generic SQL for unknown platforms"""
        
        # Select first 10 columns or all if fewer
        if len(schema['all_column_names']) <= 10:
            select_clause = "*"
        else:
            select_clause = ", ".join(schema['all_column_names'][:10])
        
        where_clause = ""
        order_clause = ""
        
        if date_col:
            where_clause = f"WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {analysis['days']} DAY)"
            order_clause = f"ORDER BY {date_col} DESC"
        
        return f"""
SELECT {select_clause}
FROM {table}
{where_clause}
{order_clause}
LIMIT 15
        """.strip()
    
    def _find_best_date_column(self, date_columns: List[str]) -> Optional[str]:
        """Find the most appropriate date column"""
        if not date_columns:
            return None
        
        # Preferred patterns
        preferred = ['date', 'order_date', 'created_date', 'ship_date', 'transaction_date', 'Date']
        
        for pref in preferred:
            for col in date_columns:
                if pref.lower() in col.lower():
                    return col
        
        # Return first date column
        return date_columns[0]
    
    def _extract_time_range(self, question: str) -> int:
        """Extract time range from question"""
        
        # Check for specific mentions
        if 'yesterday' in question:
            return 1
        if 'last week' in question or '7 days' in question:
            return 7
        if 'last month' in question or '30 days' in question:
            return 30
        if 'last quarter' in question or '90 days' in question:
            return 90
        
        # Look for number + days pattern
        match = re.search(r'(\d+)\s*days?', question)
        if match:
            return int(match.group(1))
        
        # Default
        return 28
    
    def _extract_strings(self, mcp_result: Dict) -> List[str]:
        """Extract clean strings from MCP result"""
        strings = []
        
        if mcp_result and 'content' in mcp_result:
            for item in mcp_result['content']:
                if isinstance(item, str):
                    cleaned = item.strip().strip('"').strip("'")
                    if cleaned:
                        strings.append(cleaned)
                elif isinstance(item, dict) and 'text' in item:
                    cleaned = item['text'].strip().strip('"').strip("'")
                    if cleaned:
                        strings.append(cleaned)
        
        return strings


# Convenience function for simple usage
async def query_bigquery(question: str) -> Dict[str, Any]:
    """
    Simple interface for querying BigQuery
    
    Usage:
        result = await query_bigquery("Show me recent ShipStation orders")
    """
    connector = BigQueryConnector()
    return await connector.query(question)