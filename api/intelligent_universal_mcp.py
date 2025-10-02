# api/intelligent_universal_mcp.py - FINAL DEBUGGED VERSION with TRUE AI Intelligence
import os
import logging
import json
import asyncio
import aiohttp
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List, Tuple, Optional
from functools import lru_cache

logger = logging.getLogger(__name__)

class UniversalMCP:
    """Single, intelligent MCP client with comprehensive debugging"""
    
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(UniversalMCP, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if hasattr(self, '_initialized') and self._initialized:
            return
            
        self.server_url = os.getenv("BIGQUERY_MCP_URL", "https://bigquery.fridaysolutions.ai/mcp")
        self.session = None
        self.request_id = 0
        
        # Smart caches
        self._table_cache = {}
        self._schema_cache = {}
        self._cache_timestamps = {}
        
        # Initialize OpenAI for true AI intelligence
        self.openai_client = None
        try:
            import openai
            if os.getenv("OPENAI_API_KEY"):
                self.openai_client = openai.OpenAI(api_key=os.getenv("OPENAI_API_KEY"))
                logger.info("OpenAI client initialized for AI-powered decision making")
        except Exception as e:
            logger.error(f"OpenAI initialization failed: {e}")
        
        self._initialized = True
        logger.info(f"Universal MCP initialized: {self.server_url}")

    async def get_session(self):
        """Optimized session"""
        if self.session is None or self.session.closed:
            timeout = aiohttp.ClientTimeout(total=15, connect=5)
            connector = aiohttp.TCPConnector(limit=5, keepalive_timeout=10)
            self.session = aiohttp.ClientSession(
                timeout=timeout, 
                connector=connector,
                headers={"Content-Type": "application/json"}
            )
        return self.session

    async def call_tool(self, tool_name: str, parameters: dict) -> dict:
        """MCP call with debugging"""
        self.request_id += 1
        
        request_data = {
            "jsonrpc": "2.0",
            "id": self.request_id,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": parameters}
        }

        try:
            session = await self.get_session()
            
            async with session.post(self.server_url, json=request_data) as response:
                if response.status != 200:
                    logger.error(f"MCP HTTP {response.status} for {tool_name}")
                    return {"isError": True, "error": f"HTTP {response.status}"}
                
                data = await response.json()
                if "error" in data:
                    logger.error(f"MCP Error in {tool_name}: {data['error']}")
                    return {"isError": True, "error": data['error'].get('message', 'Unknown')}
                
                return data.get("result", {})
                
        except Exception as e:
            logger.error(f"MCP Exception in {tool_name}: {e}")
            return {"isError": True, "error": str(e)}

    async def execute_sql(self, sql: str) -> dict:
        """Execute SQL with comprehensive debugging"""
        start = time.time()
        logger.info(f"🔍 EXECUTING SQL: {sql[:200]}...")
        
        result = await self.call_tool("execute_sql", {"sql": sql})
        exec_time = time.time() - start
        
        if result.get("isError"):
            logger.error(f"❌ SQL FAILED in {exec_time:.2f}s: {result.get('error')}")
        else:
            count = len(result.get("content", []))
            logger.info(f"✅ SQL SUCCESS in {exec_time:.2f}s: {count} rows")
        
        return result

    def _is_cache_valid(self, key: str, ttl_min: int = 5) -> bool:
        """Check cache validity"""
        if key not in self._cache_timestamps:
            return False
        return datetime.now() < self._cache_timestamps[key] + timedelta(minutes=ttl_min)

    async def get_all_tables_fast(self) -> Dict:
        """Get all tables with debugging"""
        cache_key = "all_tables"
        
        if self._is_cache_valid(cache_key) and cache_key in self._table_cache:
            logger.info("📋 Using cached table discovery")
            return self._table_cache[cache_key]
        
        start = time.time()
        project = os.getenv("GOOGLE_CLOUD_PROJECT", "data-tables-for-zoho")
        logger.info(f"🔍 Discovering tables in project: {project}")
        
        # Get datasets
        datasets_result = await self.call_tool("list_dataset_ids", {"project": project})
        datasets = self._extract_names(datasets_result)
        logger.info(f"📂 Found datasets: {datasets}")
        
        tables_by_dataset = {}
        priority_datasets = [d for d in datasets if any(key in d.lower() for key in ['analytics', 'new_data'])]
        other_datasets = [d for d in datasets if d not in priority_datasets]
        
        for dataset in (priority_datasets + other_datasets[:3]):
            logger.info(f"📊 Getting tables from dataset: {dataset}")
            tables_result = await self.call_tool("list_table_ids", {"dataset": dataset, "project": project})
            table_names = self._extract_names(tables_result)
            tables_by_dataset[dataset] = table_names
            logger.info(f"   Found {len(table_names)} tables in {dataset}")
        
        result = {project: tables_by_dataset}
        
        # Cache it
        self._table_cache[cache_key] = result
        self._cache_timestamps[cache_key] = datetime.now()
        
        discovery_time = time.time() - start
        total_tables = sum(len(tables) for tables in tables_by_dataset.values())
        logger.info(f"📋 Table discovery completed: {total_tables} tables in {discovery_time:.2f}s")
        
        return result

    async def get_table_schema_with_ai_analysis(self, project: str, dataset: str, table: str, question: str) -> Dict:
        """Get table schema with AI-powered analysis for the specific question"""
        cache_key = f"{project}.{dataset}.{table}.{hash(question)}"
        
        if self._is_cache_valid(cache_key) and cache_key in self._schema_cache:
            logger.info(f"📊 Using cached schema for {table}")
            return self._schema_cache[cache_key]
        
        logger.info(f"🔍 Getting schema for {table} with AI analysis")
        
        try:
            schema_result = await self.call_tool("get_table_info", {
                "dataset": dataset, "table": table, "project": project
            })
            
            if schema_result and schema_result.get('content'):
                schema_text = schema_result['content'][0].get('text', '')
                if schema_text:
                    schema_data = json.loads(schema_text)
                    
                    # CRITICAL: Use AI to analyze schema in context of question
                    parsed_schema = await self._ai_analyze_schema_for_question(
                        schema_data.get('Schema', []), question, table
                    )
                    
                    # Debug logging
                    logger.info(f"📊 SCHEMA DEBUG for {table}:")
                    logger.info(f"   Available columns: {parsed_schema.get('columns', [])}")
                    logger.info(f"   Location columns: {parsed_schema.get('location_columns', [])}")
                    logger.info(f"   Date columns: {parsed_schema.get('date_columns', [])}")
                    logger.info(f"   Best column for question: {parsed_schema.get('best_column_for_question')}")
                    
                    # Cache it
                    self._schema_cache[cache_key] = parsed_schema
                    self._cache_timestamps[cache_key] = datetime.now()
                    
                    return parsed_schema
        
        except Exception as e:
            logger.error(f"❌ Schema fetch failed for {table}: {e}")
        
        return {"columns": [], "location_columns": [], "date_columns": [], "best_column_for_question": None}

    async def _ai_analyze_schema_for_question(self, schema_fields: List[Dict], question: str, table_name: str) -> Dict:
        """Use AI to analyze schema in context of the specific question - THIS IS THE KEY FIX"""
        
        if not self.openai_client:
            logger.warning("⚠️ No OpenAI client - falling back to basic analysis")
            return self._basic_schema_analysis(schema_fields)
        
        # Prepare schema information for AI
        columns_info = []
        for field in schema_fields:
            col_name = field.get('Name', '')
            col_type = field.get('Type', '')
            if col_name:
                columns_info.append(f"{col_name} ({col_type})")
        
        # AI prompt for intelligent column selection
        ai_prompt = f"""You are analyzing a BigQuery table schema to answer a specific question.

TABLE: {table_name}
QUESTION: {question}

AVAILABLE COLUMNS:
{chr(10).join(columns_info)}

Your task: Select the BEST column to answer this specific question.

Rules:
1. If question asks about "state" → prefer columns with "state" in name
2. If question asks about "city" → prefer columns with "city" in name  
3. If question asks about geographic location → prefer location-related columns
4. If question asks about dates/time → prefer date/datetime columns

Respond with ONLY a JSON object:
{{
    "best_column": "exact_column_name",
    "reasoning": "why this column is best for this question",
    "column_type": "location|date|metric|other"
}}"""

        try:
            logger.info(f"🤖 Asking AI to analyze schema for: {question}")
            
            response = self.openai_client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": ai_prompt}],
                max_tokens=200,
                temperature=0.1
            )
            
            ai_response = response.choices[0].message.content.strip()
            logger.info(f"🤖 AI Response: {ai_response}")
            
            # FIXED: Better JSON parsing that handles markdown formatting
            try:
                # Remove markdown code blocks if present
                if ai_response.startswith("```json"):
                    ai_response = ai_response.replace("```json", "").replace("```", "").strip()
                elif ai_response.startswith("```"):
                    ai_response = ai_response.replace("```", "").strip()
                
                # Parse AI response
                ai_analysis = json.loads(ai_response)
                best_column = ai_analysis.get("best_column")
                reasoning = ai_analysis.get("reasoning", "")
                
                logger.info(f"✅ AI selected column: {best_column} - {reasoning}")
                
                # Build full schema analysis with AI insights
                parsed = self._basic_schema_analysis(schema_fields)
                parsed["best_column_for_question"] = best_column
                parsed["ai_reasoning"] = reasoning
                
                return parsed
                
            except json.JSONDecodeError as json_error:
                logger.error(f"❌ JSON parsing failed: {json_error}")
                logger.error(f"Raw AI response: {ai_response}")
                # Continue to fallback
                
        except Exception as e:
            logger.error(f"❌ AI analysis failed: {e}")
            # Fallback to basic analysis
            return self._basic_schema_analysis(schema_fields)

    def _basic_schema_analysis(self, schema_fields: List[Dict]) -> Dict:
        """Basic schema analysis as fallback"""
        parsed = {
            "columns": [],
            "date_columns": [],
            "location_columns": [],
            "numeric_columns": [],
            "string_columns": []
        }
        
        for field in schema_fields:
            col_name = field.get('Name', '')
            col_type = field.get('Type', '').upper()
            
            if not col_name:
                continue
                
            parsed["columns"].append(col_name)
            
            col_lower = col_name.lower()
            
            if col_type in ['DATE', 'DATETIME', 'TIMESTAMP']:
                parsed["date_columns"].append(col_name)
            elif col_type in ['STRING', 'TEXT']:
                parsed["string_columns"].append(col_name)
                if any(word in col_lower for word in ['state', 'city', 'country', 'postal', 'zip', 'location']):
                    parsed["location_columns"].append(col_name)
            elif col_type in ['INTEGER', 'INT64', 'FLOAT', 'FLOAT64', 'NUMERIC']:
                parsed["numeric_columns"].append(col_name)
        
        return parsed

    def _extract_names(self, result: Dict) -> List[str]:
        """Extract names from MCP result"""
        if not result or not result.get('content'):
            return []
        
        names = []
        for item in result['content']:
            if isinstance(item, str):
                names.append(item.strip().strip('"').strip("'"))
            elif isinstance(item, dict) and 'text' in item:
                names.append(item['text'].strip().strip('"').strip("'"))
        return [name for name in names if name]

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()

# Singleton
universal_mcp = UniversalMCP()

class IntelligentTableSelector:
    """Table selector with AI-powered scoring"""
    
    def __init__(self):
        self.mcp = universal_mcp

    async def find_best_table_with_ai(self, question: str) -> Tuple[str, str, str, Dict]:
        """Find best table using AI analysis"""
        start = time.time()
        
        logger.info(f"🎯 Finding best table for: {question}")
        
        # Get all tables
        all_tables = await self.mcp.get_all_tables_fast()
        
        # Score all tables and find the BEST match, not just first high score
        table_scores = []
        for dataset, table_list in all_tables[project].items():
            for table_name in table_list:
                score = await self._ai_score_table(table_name, question)
                table_scores.append((score, project, dataset, table_name))
                logger.info(f"📊 {table_name}: {score} points")
        
        # Sort by score (highest first) and take the best
        table_scores.sort(key=lambda x: x[0], reverse=True)
        
        if not table_scores or table_scores[0][0] <= 0:
            raise Exception("No suitable table found")
        
        best_score, project, dataset, table_name = table_scores[0]
        best_table = (project, dataset, table_name)
        
        logger.info(f"🏆 SELECTED TABLE: {table_name} (score: {best_score})")
        logger.info(f"🔍 All top scores: {[(score, name) for score, _, _, name in table_scores[:5]]}")
        
        # Get schema with AI analysis
        schema = await self.mcp.get_table_schema_with_ai_analysis(
            best_table[0], best_table[1], best_table[2], question
        )
        
        selection_time = time.time() - start
        logger.info(f"⚡ Table selection completed in {selection_time:.2f}s")
        
        return best_table[0], best_table[1], best_table[2], schema

    async def _ai_score_table(self, table_name: str, question: str) -> int:
        """Score table using improved AI analysis with strict platform matching"""
        
        if not self.mcp.openai_client:
            return self._basic_score_table(table_name, question)
        
        try:
            # IMPROVED: More precise AI prompt with strict platform validation
            ai_prompt = f"""You are a database table selector. Score how relevant this table is for the question.

TABLE NAME: {table_name}
QUESTION: {question}

SCORING RULES:
1. Platform Match Analysis:
   - Extract the platform mentioned in the question (shipstation, google ads, microsoft ads, facebook ads, etc.)
   - If question asks about "shipstation" but table contains "msads", "gads", "facebook", "zoho" → Score: 0
   - If question asks about "google ads" but table contains "shipstation", "msads", "facebook" → Score: 0
   - Only score high (80-100) if the platform in question MATCHES the platform in table name

2. Table Type Match:
   - If question asks about "orders shipped" → prefer "orders" tables over "campaign" or "items" tables
   - If question asks about "states" or "location" → prefer tables that likely have location data

3. Cross-platform Penalty:
   - If question explicitly mentions one platform but table is clearly from another platform → Score: 0

Examples:
- Question: "shipstation orders by state" + Table: "shipstation_orders" → Score: 90
- Question: "shipstation orders by state" + Table: "msads_campaign_history" → Score: 0
- Question: "google ads performance" + Table: "gads_daily_performance" → Score: 90
- Question: "google ads performance" + Table: "shipstation_orders" → Score: 0

Respond with ONLY a number from 0-100."""

            response = self.mcp.openai_client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": ai_prompt}],
                max_tokens=10,
                temperature=0.1
            )
            
            score_text = response.choices[0].message.content.strip()
            score = int(score_text)
            
            logger.info(f"🤖 AI scored {table_name}: {score}")
            return score
            
        except Exception as e:
            logger.warning(f"⚠️ AI scoring failed for {table_name}: {e}, using basic scoring")
            return self._basic_score_table(table_name, question)

    def _basic_score_table(self, table_name: str, question: str) -> int:
        """Basic table scoring as fallback"""
        table_lower = table_name.lower()
        question_lower = question.lower()
        score = 0
        
        # Platform matching
        if 'shipstation' in question_lower and 'shipstation' in table_lower:
            score += 100
            # Prefer orders over order_items
            if 'order_items' in table_lower:
                score -= 30
        elif 'google ads' in question_lower or 'gads' in question_lower:
            if 'gads' in table_lower:
                score += 100
        elif 'microsoft ads' in question_lower or 'msads' in question_lower:
            if 'msads' in table_lower:
                score += 100
        
        # Penalty for wrong platform
        if 'shipstation' in question_lower and any(platform in table_lower for platform in ['gads', 'msads', 'facebook', 'zoho']):
            score -= 200
        
        return max(0, score)

class AISmartSQLGenerator:
    """Generate SQL using AI intelligence"""
    
    def __init__(self):
        self.mcp = universal_mcp

    async def generate_ai_powered_sql(self, question: str, project: str, dataset: str, table: str, schema: Dict) -> str:
        """Generate SQL using AI analysis - THE ULTIMATE FIX"""
        
        table_full_name = f"`{project}.{dataset}.{table}`"
        
        # Extract time period intelligently
        days = self._extract_time_period(question)
        logger.info(f"⏱️ Extracted time period: {days} days")
        
        # Get AI-selected best column
        best_column = schema.get("best_column_for_question")
        ai_reasoning = schema.get("ai_reasoning", "")
        available_columns = schema.get("columns", [])
        date_columns = schema.get("date_columns", [])
        
        logger.info(f"🤖 AI selected column: {best_column}")
        logger.info(f"💭 AI reasoning: {ai_reasoning}")
        
        if not self.mcp.openai_client or not best_column:
            logger.warning("⚠️ Falling back to basic SQL generation")
            return self._generate_basic_sql(table_full_name, available_columns, date_columns, days)
        
        # Use AI to generate the actual SQL
        sql_prompt = f"""Generate a BigQuery SQL query to answer this question.

QUESTION: {question}
TABLE: {table_full_name}
BEST COLUMN FOR THIS QUERY: {best_column}
AVAILABLE COLUMNS: {', '.join(available_columns)}
DATE COLUMNS: {', '.join(date_columns)}
TIME PERIOD: last {days} days

Requirements:
1. Use {best_column} as the main column for grouping/analysis
2. Filter by date using the most appropriate date column for last {days} days
3. Include appropriate aggregation (COUNT, SUM, etc.)
4. Order results meaningfully (DESC for counts/totals)
5. LIMIT to 10-15 results
6. Handle NULL values properly

Generate ONLY the SQL query, no explanation."""

        try:
            logger.info(f"🤖 Generating AI-powered SQL...")
            
            response = self.mcp.openai_client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": sql_prompt}],
                max_tokens=300,
                temperature=0.1
            )
            
            ai_sql = response.choices[0].message.content.strip()
            
            # Clean up SQL (remove markdown formatting if present)
            if ai_sql.startswith("```sql"):
                ai_sql = ai_sql.replace("```sql", "").replace("```", "").strip()
            elif ai_sql.startswith("```"):
                ai_sql = ai_sql.replace("```", "").strip()
            
            logger.info(f"🤖 AI GENERATED SQL: {ai_sql}")
            
            return ai_sql
            
        except Exception as e:
            logger.error(f"❌ AI SQL generation failed: {e}")
            return self._generate_basic_sql(table_full_name, available_columns, date_columns, days)

    def _extract_time_period(self, question: str) -> int:
        """Extract time period from question"""
        q = question.lower()
        
        if 'last 7 days' in q or '7 days' in q:
            return 7
        elif 'last 14 days' in q or '14 days' in q:
            return 14
        elif 'last 30 days' in q or '30 days' in q:
            return 30
        elif 'last week' in q or 'past week' in q:
            return 7
        elif 'last month' in q or 'past month' in q:
            return 30
        else:
            return 28  # Default

    def _generate_basic_sql(self, table_name: str, columns: List[str], date_columns: List[str], days: int) -> str:
        """Basic SQL generation as fallback"""
        
        # Find date column
        date_col = None
        if date_columns:
            # Prefer ship_date over order_date for shipping queries
            for col in date_columns:
                if 'ship_date' in col.lower():
                    date_col = col
                    break
            if not date_col:
                date_col = date_columns[0]
        
        # Basic query
        if len(columns) > 0:
            first_few_cols = columns[:3]
            sql = f"SELECT {', '.join(first_few_cols)} FROM {table_name}"
        else:
            sql = f"SELECT * FROM {table_name}"
        
        if date_col:
            sql += f" WHERE DATE({date_col}) >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)"
            sql += f" ORDER BY {date_col} DESC"
        
        sql += " LIMIT 15"
        
        return sql

# MAIN FUNCTION
async def universal_intelligent_query(question: str) -> Tuple[str, Tuple[str, str, str]]:
    """Ultimate AI-powered query processor with comprehensive debugging"""
    total_start = time.time()
    
    logger.info(f"🚀 STARTING AI-POWERED QUERY PROCESSING")
    logger.info(f"❓ Question: {question}")
    
    try:
        # AI-powered table selection
        selector = IntelligentTableSelector()
        project, dataset, table, schema = await selector.find_best_table_with_ai(question)
        
        # AI-powered SQL generation
        sql_generator = AISmartSQLGenerator()
        sql = await sql_generator.generate_ai_powered_sql(question, project, dataset, table, schema)
        
        total_time = time.time() - total_start
        logger.info(f"✅ AI processing completed in {total_time:.2f}s")
        logger.info(f"🎯 Final SQL: {sql}")
        
        return sql, (project, dataset, table)
        
    except Exception as e:
        logger.error(f"❌ Universal query processing failed: {e}")
        raise e