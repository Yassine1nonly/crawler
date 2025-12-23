#!/usr/bin/env python3
"""
Web Crawler Lab - Complete Implementation
A configurable web crawler with MongoDB storage and scheduling capabilities.

Author: Lab Assignment
Date: December 2025
"""

import os
import sys
import json
import time
import requests
import logging
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from urllib.parse import urljoin, urlparse
from collections import deque
import re

# External dependencies
try:
    from bs4 import BeautifulSoup
    from pymongo import MongoClient, ASCENDING, TEXT
    from apscheduler.schedulers.background import BackgroundScheduler
    from apscheduler.triggers.cron import CronTrigger
    from apscheduler.triggers.interval import IntervalTrigger
    import feedparser
    from PyPDF2 import PdfReader
    import io
except ImportError as e:
    print(f"Missing required package: {e}")
    print("\nPlease install required packages:")
    print("pip install requests beautifulsoup4 pymongo apscheduler feedparser pypdf2 lxml")
    sys.exit(1)

# ============================================================================
# CONFIGURATION
# ============================================================================

class Config:
    """Configuration settings for the web crawler."""
    
    # MongoDB Settings
    MONGODB_URI = os.getenv('MONGODB_URI', 'mongodb://localhost:27017/')
    DATABASE_NAME = os.getenv('DATABASE_NAME', 'webcrawler_lab')
    
    # Crawler Settings
    USER_AGENT = 'WebCrawler-Lab/1.0'
    TIMEOUT = 30
    MAX_RETRIES = 3
    RETRY_DELAY = 2
    
    # Default Crawl Settings
    DEFAULT_MAX_HITS = 50
    DEFAULT_FREQUENCY = 3600  # 1 hour in seconds

# ============================================================================
# LOGGING SETUP
# ============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('crawler.log', encoding='utf-8')
    ]
)
logger = logging.getLogger(__name__)

# ============================================================================
# DATABASE MANAGER
# ============================================================================

class DatabaseManager:
    """Manages MongoDB operations for the web crawler."""
    
    def __init__(self, uri: str, db_name: str):
        """Initialize database connection."""
        try:
            self.client = MongoClient(uri, serverSelectionTimeoutMS=5000)
            self.client.server_info()  # Test connection
            self.db = self.client[db_name]
            self.sources = self.db.sources
            self.crawled_data = self.db.crawled_data
            self._create_indexes()
            logger.info(f"✓ Connected to MongoDB: {db_name}")
        except Exception as e:
            logger.error(f"✗ Failed to connect to MongoDB: {e}")
            logger.error("Make sure MongoDB is running on localhost:27017")
            sys.exit(1)
    
    def _create_indexes(self):
        """Create database indexes for efficient querying."""
        # Source indexes
        self.sources.create_index([('url', ASCENDING)], unique=True)
        self.sources.create_index([('status', ASCENDING)])
        
        # Crawled data indexes
        self.crawled_data.create_index([('source_url', ASCENDING)])
        self.crawled_data.create_index([('crawled_at', ASCENDING)])
        self.crawled_data.create_index([('content_type', ASCENDING)])
        
        # Text search index
        self.crawled_data.create_index([
            ('title', TEXT),
            ('content', TEXT),
            ('url', TEXT)
        ])
        logger.info("✓ Database indexes created")
    
    def add_source(self, url: str, name: str, schedule: Optional[str] = None,
                   frequency: Optional[int] = None, max_hits: int = Config.DEFAULT_MAX_HITS,
                   source_type: str = 'html') -> Dict[str, Any]:
        """Add a new source to crawl."""
        source = {
            'url': url,
            'name': name,
            'source_type': source_type,
            'schedule': schedule,
            'frequency': frequency,
            'max_hits': max_hits,
            'status': 'active',
            'created_at': datetime.now(),
            'last_crawled': None,
            'crawl_count': 0
        }
        
        try:
            result = self.sources.insert_one(source)
            source['_id'] = result.inserted_id
            logger.info(f"✓ Added source: {name} ({url})")
            return source
        except Exception as e:
            logger.error(f"✗ Failed to add source {url}: {e}")
            return None
    
    def get_source(self, url: str) -> Optional[Dict[str, Any]]:
        """Get a source by URL."""
        return self.sources.find_one({'url': url})
    
    def list_sources(self, status: Optional[str] = None) -> List[Dict[str, Any]]:
        """List all sources, optionally filtered by status."""
        query = {'status': status} if status else {}
        return list(self.sources.find(query))
    
    def update_source(self, url: str, updates: Dict[str, Any]) -> bool:
        """Update a source's configuration."""
        try:
            result = self.sources.update_one(
                {'url': url},
                {'$set': updates}
            )
            return result.modified_count > 0
        except Exception as e:
            logger.error(f"✗ Failed to update source {url}: {e}")
            return False
    
    def delete_source(self, url: str) -> bool:
        """Delete a source and its crawled data."""
        try:
            self.sources.delete_one({'url': url})
            self.crawled_data.delete_many({'source_url': url})
            logger.info(f"✓ Deleted source: {url}")
            return True
        except Exception as e:
            logger.error(f"✗ Failed to delete source {url}: {e}")
            return False
    
    def save_crawled_data(self, data: Dict[str, Any]) -> bool:
        """Save crawled data to database."""
        try:
            data['crawled_at'] = datetime.now()
            self.crawled_data.insert_one(data)
            return True
        except Exception as e:
            logger.error(f"✗ Failed to save data: {e}")
            return False
    
    def search_data(self, keyword: str, limit: int = 10) -> List[Dict[str, Any]]:
        """Search crawled data by keyword."""
        try:
            results = self.crawled_data.find(
                {'$text': {'$search': keyword}},
                {'score': {'$meta': 'textScore'}}
            ).sort([('score', {'$meta': 'textScore'})]).limit(limit)
            
            return [{
                'title': doc.get('title', 'N/A'),
                'url': doc.get('url', 'N/A'),
                'content_preview': doc.get('content', '')[:200] + '...',
                'content_type': doc.get('content_type', 'N/A'),
                'crawled_at': doc.get('crawled_at', 'N/A')
            } for doc in results]
        except Exception as e:
            logger.error(f"✗ Search failed: {e}")
            return []
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get crawler statistics."""
        return {
            'total_sources': self.sources.count_documents({}),
            'active_sources': self.sources.count_documents({'status': 'active'}),
            'total_crawled_pages': self.crawled_data.count_documents({}),
            'crawled_today': self.crawled_data.count_documents({
                'crawled_at': {'$gte': datetime.now().replace(hour=0, minute=0, second=0)}
            })
        }

# ============================================================================
# CONTENT PARSER
# ============================================================================

class ContentParser:
    """Parses different content types."""
    
    @staticmethod
    def parse_html(content: str, url: str) -> Dict[str, Any]:
        """Parse HTML content."""
        soup = BeautifulSoup(content, 'html.parser')
        
        # Remove script and style elements
        for script in soup(['script', 'style', 'nav', 'footer']):
            script.decompose()
        
        # Extract title
        title = soup.title.string if soup.title else urlparse(url).netloc
        
        # Extract text content
        text = soup.get_text(separator=' ', strip=True)
        
        # Extract links
        links = [urljoin(url, a.get('href', '')) for a in soup.find_all('a', href=True)]
        
        return {
            'title': title,
            'content': text[:5000],  # Limit content size
            'links': links[:50],  # Limit links
            'content_type': 'html'
        }
    
    @staticmethod
    def parse_xml(content: str, url: str) -> Dict[str, Any]:
        """Parse XML content."""
        soup = BeautifulSoup(content, 'xml')
        text = soup.get_text(separator=' ', strip=True)
        
        return {
            'title': urlparse(url).path.split('/')[-1],
            'content': text[:5000],
            'links': [],
            'content_type': 'xml'
        }
    
    @staticmethod
    def parse_rss(url: str) -> List[Dict[str, Any]]:
        """Parse RSS feed."""
        feed = feedparser.parse(url)
        items = []
        
        for entry in feed.entries[:20]:  # Limit to 20 entries
            items.append({
                'title': entry.get('title', 'N/A'),
                'content': entry.get('summary', entry.get('description', ''))[:5000],
                'url': entry.get('link', url),
                'links': [entry.get('link', '')],
                'content_type': 'rss',
                'published': entry.get('published', None)
            })
        
        return items
    
    @staticmethod
    def parse_pdf(content: bytes, url: str) -> Dict[str, Any]:
        """Parse PDF content."""
        try:
            pdf = PdfReader(io.BytesIO(content))
            text = ''
            for page in pdf.pages[:10]:  # Limit to first 10 pages
                text += page.extract_text() + ' '
            
            return {
                'title': urlparse(url).path.split('/')[-1],
                'content': text[:5000],
                'links': [],
                'content_type': 'pdf'
            }
        except Exception as e:
            logger.error(f"✗ Failed to parse PDF: {e}")
            return None
    
    @staticmethod
    def parse_text(content: str, url: str) -> Dict[str, Any]:
        """Parse plain text content."""
        return {
            'title': urlparse(url).path.split('/')[-1],
            'content': content[:5000],
            'links': [],
            'content_type': 'txt'
        }

# ============================================================================
# WEB CRAWLER
# ============================================================================

class WebCrawler:
    """Main web crawler class."""
    
    def __init__(self, db_manager: DatabaseManager):
        """Initialize the crawler."""
        self.db = db_manager
        self.session = requests.Session()
        self.session.headers.update({'User-Agent': Config.USER_AGENT})
    
    def _fetch_url(self, url: str) -> Optional[requests.Response]:
        """Fetch URL with retry logic."""
        for attempt in range(Config.MAX_RETRIES):
            try:
                response = self.session.get(url, timeout=Config.TIMEOUT)
                response.raise_for_status()
                return response
            except requests.RequestException as e:
                logger.warning(f"Attempt {attempt + 1}/{Config.MAX_RETRIES} failed for {url}: {e}")
                if attempt < Config.MAX_RETRIES - 1:
                    time.sleep(Config.RETRY_DELAY)
        
        return None
    
    def _detect_content_type(self, response: requests.Response, url: str) -> str:
        """Detect content type from response."""
        content_type = response.headers.get('Content-Type', '').lower()
        
        if 'application/pdf' in content_type or url.endswith('.pdf'):
            return 'pdf'
        elif 'application/xml' in content_type or 'text/xml' in content_type:
            return 'xml'
        elif 'text/plain' in content_type or url.endswith('.txt'):
            return 'txt'
        elif 'rss' in content_type or 'feed' in url.lower():
            return 'rss'
        else:
            return 'html'
    
    def crawl(self, source_url: str, max_hits: Optional[int] = None) -> Dict[str, Any]:
        """Crawl a source URL."""
        logger.info(f"🕷️  Starting crawl: {source_url}")
        
        source = self.db.get_source(source_url)
        if not source:
            logger.error(f"✗ Source not found: {source_url}")
            return {'success': False, 'error': 'Source not found'}
        
        max_hits = max_hits or source.get('max_hits', Config.DEFAULT_MAX_HITS)
        crawled_count = 0
        crawled_urls = set()
        queue = deque([source_url])
        
        while queue and crawled_count < max_hits:
            url = queue.popleft()
            
            if url in crawled_urls:
                continue
            
            # Fetch URL
            response = self._fetch_url(url)
            if not response:
                continue
            
            crawled_urls.add(url)
            
            # Detect content type
            content_type = self._detect_content_type(response, url)
            
            # Parse content
            try:
                if content_type == 'rss':
                    items = ContentParser.parse_rss(url)
                    for item in items:
                        item['source_url'] = source_url
                        self.db.save_crawled_data(item)
                        crawled_count += 1
                        if crawled_count >= max_hits:
                            break
                elif content_type == 'pdf':
                    parsed = ContentParser.parse_pdf(response.content, url)
                    if parsed:
                        parsed['url'] = url
                        parsed['source_url'] = source_url
                        self.db.save_crawled_data(parsed)
                        crawled_count += 1
                elif content_type == 'xml':
                    parsed = ContentParser.parse_xml(response.text, url)
                    parsed['url'] = url
                    parsed['source_url'] = source_url
                    self.db.save_crawled_data(parsed)
                    crawled_count += 1
                elif content_type == 'txt':
                    parsed = ContentParser.parse_text(response.text, url)
                    parsed['url'] = url
                    parsed['source_url'] = source_url
                    self.db.save_crawled_data(parsed)
                    crawled_count += 1
                else:  # html
                    parsed = ContentParser.parse_html(response.text, url)
                    parsed['url'] = url
                    parsed['source_url'] = source_url
                    self.db.save_crawled_data(parsed)
                    crawled_count += 1
                    
                    # Add links to queue if it's the source URL
                    if url == source_url and crawled_count < max_hits:
                        for link in parsed.get('links', [])[:20]:
                            if link.startswith('http') and link not in crawled_urls:
                                queue.append(link)
                
            except Exception as e:
                logger.error(f"✗ Failed to parse {url}: {e}")
        
        # Update source
        self.db.update_source(source_url, {
            'last_crawled': datetime.now(),
            'crawl_count': source.get('crawl_count', 0) + 1
        })
        
        logger.info(f"✓ Crawl complete: {source_url} ({crawled_count} pages)")
        return {'success': True, 'crawled_count': crawled_count}

# ============================================================================
# SCHEDULER
# ============================================================================

class CrawlScheduler:
    """Manages scheduled crawling tasks."""
    
    def __init__(self, crawler: WebCrawler, db_manager: DatabaseManager):
        """Initialize the scheduler."""
        self.crawler = crawler
        self.db = db_manager
        self.scheduler = BackgroundScheduler()
        self.scheduler.start()
        logger.info("✓ Scheduler started")
    
    def schedule_source(self, source: Dict[str, Any]):
        """Schedule a source for crawling."""
        source_id = str(source['_id'])
        url = source['url']
        
        # Remove existing job if any
        if self.scheduler.get_job(source_id):
            self.scheduler.remove_job(source_id)
        
        # Add new job
        if source.get('schedule'):
            # Cron-based scheduling
            trigger = CronTrigger.from_crontab(source['schedule'])
            self.scheduler.add_job(
                self.crawler.crawl,
                trigger=trigger,
                args=[url],
                id=source_id,
                name=f"Crawl {source['name']}"
            )
            logger.info(f"✓ Scheduled {source['name']} with cron: {source['schedule']}")
        elif source.get('frequency'):
            # Interval-based scheduling
            trigger = IntervalTrigger(seconds=source['frequency'])
            self.scheduler.add_job(
                self.crawler.crawl,
                trigger=trigger,
                args=[url],
                id=source_id,
                name=f"Crawl {source['name']}"
            )
            logger.info(f"✓ Scheduled {source['name']} every {source['frequency']} seconds")
    
    def load_sources(self):
        """Load and schedule all active sources."""
        sources = self.db.list_sources(status='active')
        for source in sources:
            if source.get('schedule') or source.get('frequency'):
                self.schedule_source(source)
        logger.info(f"✓ Loaded {len(sources)} active sources")
    
    def get_jobs(self) -> List[str]:
        """Get list of scheduled jobs."""
        jobs = []
        for job in self.scheduler.get_jobs():
            jobs.append(f"{job.name} - Next run: {job.next_run_time}")
        return jobs
    
    def shutdown(self):
        """Shutdown the scheduler."""
        self.scheduler.shutdown()
        logger.info("✓ Scheduler stopped")

# ============================================================================
# COMMAND LINE INTERFACE
# ============================================================================

class CLI:
    """Command-line interface for the web crawler."""
    
    def __init__(self, db: DatabaseManager, crawler: WebCrawler, scheduler: CrawlScheduler):
        """Initialize CLI."""
        self.db = db
        self.crawler = crawler
        self.scheduler = scheduler
    
    def print_menu(self):
        """Display main menu."""
        print("\n" + "="*60)
        print("           WEB CRAWLER - MAIN MENU")
        print("="*60)
        print("1.  Add Source")
        print("2.  List Sources")
        print("3.  Update Source")
        print("4.  Delete Source")
        print("5.  Crawl Now")
        print("6.  Search Data")
        print("7.  View Statistics")
        print("8.  View Scheduled Jobs")
        print("9.  Export Data")
        print("0.  Exit")
        print("="*60)
    
    def add_source_interactive(self):
        """Interactive source addition."""
        print("\n--- Add New Source ---")
        url = input("Enter URL: ").strip()
        name = input("Enter name: ").strip()
        
        print("\nContent Type:")
        print("1. HTML (default)")
        print("2. RSS Feed")
        print("3. XML")
        print("4. PDF")
        print("5. Text")
        content_type = input("Select (1-5, default=1): ").strip() or "1"
        
        type_map = {'1': 'html', '2': 'rss', '3': 'xml', '4': 'pdf', '5': 'txt'}
        source_type = type_map.get(content_type, 'html')
        
        print("\nScheduling:")
        print("1. Cron expression (e.g., '0 */6 * * *' for every 6 hours)")
        print("2. Frequency in seconds (e.g., 3600 for every hour)")
        schedule_type = input("Select (1-2): ").strip()
        
        schedule = None
        frequency = None
        
        if schedule_type == '1':
            schedule = input("Enter cron expression: ").strip()
        else:
            freq_input = input("Enter frequency in seconds: ").strip()
            frequency = int(freq_input) if freq_input else Config.DEFAULT_FREQUENCY
        
        max_hits = input(f"Max pages to crawl (default={Config.DEFAULT_MAX_HITS}): ").strip()
        max_hits = int(max_hits) if max_hits else Config.DEFAULT_MAX_HITS
        
        # Add source
        source = self.db.add_source(url, name, schedule, frequency, max_hits, source_type)
        if source:
            self.scheduler.schedule_source(source)
            print(f"\n✓ Source added successfully!")
        else:
            print(f"\n✗ Failed to add source")
    
    def list_sources_interactive(self):
        """List all sources."""
        sources = self.db.list_sources()
        
        if not sources:
            print("\n📋 No sources found")
            return
        
        print(f"\n📋 Found {len(sources)} sources:")
        print("-" * 80)
        
        for i, source in enumerate(sources, 1):
            schedule_info = source.get('schedule') or f"{source.get('frequency')}s"
            last_crawled = source.get('last_crawled', 'Never')
            if isinstance(last_crawled, datetime):
                last_crawled = last_crawled.strftime('%Y-%m-%d %H:%M')
            
            print(f"\n{i}. {source['name']}")
            print(f"   URL: {source['url']}")
            print(f"   Type: {source.get('source_type', 'html')}")
            print(f"   Schedule: {schedule_info}")
            print(f"   Status: {source['status']}")
            print(f"   Last crawled: {last_crawled}")
            print(f"   Crawl count: {source.get('crawl_count', 0)}")
    
    def update_source_interactive(self):
        """Update a source."""
        url = input("\nEnter source URL to update: ").strip()
        source = self.db.get_source(url)
        
        if not source:
            print("✗ Source not found")
            return
        
        print(f"\nUpdating: {source['name']}")
        print("Leave blank to keep current value")
        
        name = input(f"Name [{source['name']}]: ").strip()
        status = input(f"Status [{source['status']}]: ").strip()
        max_hits = input(f"Max hits [{source.get('max_hits')}]: ").strip()
        
        updates = {}
        if name:
            updates['name'] = name
        if status:
            updates['status'] = status
        if max_hits:
            updates['max_hits'] = int(max_hits)
        
        if updates:
            if self.db.update_source(url, updates):
                print("✓ Source updated")
                # Reload scheduler
                self.scheduler.load_sources()
            else:
                print("✗ Update failed")
    
    def delete_source_interactive(self):
        """Delete a source."""
        url = input("\nEnter source URL to delete: ").strip()
        confirm = input(f"Are you sure you want to delete {url}? (yes/no): ").strip().lower()
        
        if confirm == 'yes':
            if self.db.delete_source(url):
                print("✓ Source deleted")
            else:
                print("✗ Delete failed")
    
    def crawl_now_interactive(self):
        """Crawl a source immediately."""
        url = input("\nEnter source URL to crawl: ").strip()
        max_hits = input("Max pages (press Enter for default): ").strip()
        max_hits = int(max_hits) if max_hits else None
        
        print(f"\n🕷️  Crawling {url}...")
        result = self.crawler.crawl(url, max_hits)
        
        if result.get('success'):
            print(f"✓ Crawled {result.get('crawled_count', 0)} pages")
        else:
            print(f"✗ Crawl failed: {result.get('error')}")
    
    def search_interactive(self):
        """Search crawled data."""
        keyword = input("\nEnter search keyword: ").strip()
        limit = input("Number of results (default=10): ").strip()
        limit = int(limit) if limit else 10
        
        print(f"\n🔍 Searching for '{keyword}'...")
        results = self.db.search_data(keyword, limit)
        
        if not results:
            print("No results found")
            return
        
        print(f"\n✓ Found {len(results)} results:")
        print("-" * 80)
        
        for i, result in enumerate(results, 1):
            print(f"\n{i}. {result['title']}")
            print(f"   URL: {result['url']}")
            print(f"   Type: {result['content_type']}")
            print(f"   Preview: {result['content_preview']}")
            print(f"   Crawled: {result['crawled_at']}")
    
    def view_statistics(self):
        """Display statistics."""
        stats = self.db.get_statistics()
        
        print("\n📈 Crawler Statistics:")
        print("-" * 40)
        print(f"Total sources: {stats['total_sources']}")
        print(f"Active sources: {stats['active_sources']}")
        print(f"Total crawled pages: {stats['total_crawled_pages']}")
        print(f"Crawled today: {stats['crawled_today']}")
    
    def view_jobs(self):
        """View scheduled jobs."""
        jobs = self.scheduler.get_jobs()
        
        if not jobs:
            print("\n⏰ No scheduled jobs")
            return
        
        print(f"\n⏰ Scheduled Jobs ({len(jobs)}):")
        print("-" * 60)
        for job in jobs:
            print(f"  • {job}")
    
    def export_data(self):
        """Export crawled data."""
        print("\n--- Export Data ---")
        keyword = input("Search keyword (or press Enter for all): ").strip()
        filename = input("Output filename (default=export.json): ").strip() or "export.json"
        
        if keyword:
            data = self.db.search_data(keyword, limit=1000)
        else:
            data = list(self.db.crawled_data.find().limit(1000))
        
        # Convert ObjectId to string
        for item in data:
            if '_id' in item:
                item['_id'] = str(item['_id'])
            if 'crawled_at' in item and isinstance(item['crawled_at'], datetime):
                item['crawled_at'] = item['crawled_at'].isoformat()
        
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        print(f"✓ Exported {len(data)} records to {filename}")
    
    def run(self):
        """Run the CLI."""
        while True:
            self.print_menu()
            choice = input("\nEnter choice (0-9): ").strip()
            
            try:
                if choice == '0':
                    print("\nGoodbye!")
                    break
                elif choice == '1':
                    self.add_source_interactive()
                elif choice == '2':
                    self.list_sources_interactive()
                elif choice == '3':
                    self.update_source_interactive()
                elif choice == '4':
                    self.delete_source_interactive()
                elif choice == '5':
                    self.crawl_now_interactive()
                elif choice == '6':
                    self.search_interactive()
                elif choice == '7':
                    self.view_statistics()
                elif choice == '8':
                    self.view_jobs()
                elif choice == '9':
                    self.export_data()
                else:
                    print("Invalid choice")
            except KeyboardInterrupt:
                print("\n\nOperation cancelled")
            except Exception as e:
                logger.error(f"Error: {e}")
                print(f"\n✗ Error: {e}")
            
            input("\nPress Enter to continue...")

# ============================================================================
# MAIN APPLICATION
# ============================================================================

def main():
    """Main application entry point."""
    print("\n" + "="*60)
    print("  WEB CRAWLER LAB - Complete Implementation")
    print("="*60)
    print("\nInitializing...\n")
    
    # Initialize components
    db = DatabaseManager(Config.MONGODB_URI, Config.DATABASE_NAME)
    crawler = WebCrawler(db)
    scheduler = CrawlScheduler(crawler, db)
    
    # Load existing scheduled sources
    scheduler.load_sources()
    
    # Start CLI
    cli = CLI(db, crawler, scheduler)
    
    try:
        cli.run()
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    finally:
        scheduler.shutdown()
        print("✓ Application closed")

if __name__ == '__main__':
    main()