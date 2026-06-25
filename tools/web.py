"""
Web Tool - Web scraping and HTTP requests.
"""
import asyncio
from typing import Optional, List, Dict, Any
from urllib.parse import urlparse
import structlog
from pydantic import BaseModel, Field
from langchain.tools import BaseTool

logger = structlog.get_logger(__name__)


class WebPage(BaseModel):
    """Scraped web page content."""
    url: str
    title: Optional[str] = None
    text_content: str
    links: List[str] = Field(default_factory=list)
    status_code: int
    content_type: Optional[str] = None


class SearchResult(BaseModel):
    """A search result item."""
    title: str
    url: str
    snippet: str


class WebSearchTool(BaseTool):
    """
    LangChain tool for web operations.
    
    Note: This is a simplified implementation. For production,
    integrate with a search API (Google, Bing, DuckDuckGo).
    
    Currently supports:
    - URL fetching and content extraction
    """
    
    name: str = "web_search"
    description: str = """Search the web or fetch URL content.
    Input should be a URL to fetch content from.
    Returns the text content of the page.
    For actual web searches, use external search APIs.
    """
    
    timeout_seconds: int = 30
    max_content_length: int = 50000
    
    # URL validation
    allowed_schemes: List[str] = Field(default_factory=lambda: ["http", "https"])
    blocked_domains: List[str] = Field(default_factory=list)
    
    def _is_url_allowed(self, url: str) -> bool:
        """Validate URL."""
        try:
            parsed = urlparse(url)
            
            if parsed.scheme not in self.allowed_schemes:
                return False
            
            if not parsed.netloc:
                return False
            
            if any(blocked in parsed.netloc for blocked in self.blocked_domains):
                return False
            
            return True
            
        except Exception:
            return False
    
    def _run(self, url: str) -> str:
        """Fetch URL synchronously."""
        import requests
        from bs4 import BeautifulSoup
        
        url = url.strip()
        
        if not self._is_url_allowed(url):
            return f"Error: URL not allowed or invalid: {url}"
        
        try:
            response = requests.get(
                url,
                timeout=self.timeout_seconds,
                headers={
                    "User-Agent": "Mozilla/5.0 (compatible; AI-Orchestrator/1.0)"
                }
            )
            
            response.raise_for_status()
            
            # Parse HTML
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # Remove script and style elements
            for element in soup(['script', 'style', 'nav', 'footer', 'header']):
                element.decompose()
            
            # Get text
            text = soup.get_text(separator='\n', strip=True)
            
            # Truncate if needed
            if len(text) > self.max_content_length:
                text = text[:self.max_content_length] + "\n... (content truncated)"
            
            # Get title
            title = soup.title.string if soup.title else "No title"
            
            logger.info(
                "URL fetched",
                url=url,
                status_code=response.status_code,
                content_length=len(text)
            )
            
            return f"Title: {title}\n\nContent:\n{text}"
            
        except requests.Timeout:
            return f"Error: Request timed out after {self.timeout_seconds}s"
        except requests.RequestException as e:
            return f"Error fetching URL: {str(e)}"
        except Exception as e:
            return f"Error processing content: {str(e)}"
    
    async def _arun(self, url: str) -> str:
        """Fetch URL asynchronously."""
        import aiohttp
        from bs4 import BeautifulSoup
        
        url = url.strip()
        
        if not self._is_url_allowed(url):
            return f"Error: URL not allowed or invalid: {url}"
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(total=self.timeout_seconds),
                    headers={
                        "User-Agent": "Mozilla/5.0 (compatible; AI-Orchestrator/1.0)"
                    }
                ) as response:
                    response.raise_for_status()
                    html = await response.text()
            
            # Parse HTML
            soup = BeautifulSoup(html, 'html.parser')
            
            # Remove script and style elements
            for element in soup(['script', 'style', 'nav', 'footer', 'header']):
                element.decompose()
            
            # Get text
            text = soup.get_text(separator='\n', strip=True)
            
            # Truncate if needed
            if len(text) > self.max_content_length:
                text = text[:self.max_content_length] + "\n... (content truncated)"
            
            # Get title
            title = soup.title.string if soup.title else "No title"
            
            logger.info(
                "URL fetched async",
                url=url,
                content_length=len(text)
            )
            
            return f"Title: {title}\n\nContent:\n{text}"
            
        except asyncio.TimeoutError:
            return f"Error: Request timed out after {self.timeout_seconds}s"
        except Exception as e:
            return f"Error: {str(e)}"


async def fetch_url(
    url: str,
    timeout: int = 30,
    extract_links: bool = False
) -> WebPage:
    """
    Fetch a URL and extract content.
    
    Args:
        url: URL to fetch
        timeout: Request timeout
        extract_links: Whether to extract links from the page
        
    Returns:
        WebPage with extracted content
    """
    import aiohttp
    from bs4 import BeautifulSoup
    from urllib.parse import urljoin
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                url,
                timeout=aiohttp.ClientTimeout(total=timeout),
                headers={
                    "User-Agent": "Mozilla/5.0 (compatible; AI-Orchestrator/1.0)"
                }
            ) as response:
                html = await response.text()
                status_code = response.status
                content_type = response.headers.get('content-type', '')
        
        # Parse HTML
        soup = BeautifulSoup(html, 'html.parser')
        
        # Get title
        title = soup.title.string if soup.title else None
        
        # Remove unwanted elements
        for element in soup(['script', 'style', 'nav', 'footer', 'header', 'aside']):
            element.decompose()
        
        # Get text
        text = soup.get_text(separator='\n', strip=True)
        
        # Extract links if requested
        links = []
        if extract_links:
            for a in soup.find_all('a', href=True):
                href = a['href']
                if href.startswith(('http://', 'https://')):
                    links.append(href)
                elif href.startswith('/'):
                    links.append(urljoin(url, href))
        
        return WebPage(
            url=url,
            title=title,
            text_content=text,
            links=links,
            status_code=status_code,
            content_type=content_type
        )
        
    except Exception as e:
        logger.error("URL fetch failed", url=url, error=str(e))
        raise


class MockSearchAPI:
    """
    Mock search API for development.
    
    In production, replace with actual search API integration:
    - Google Custom Search API
    - Bing Search API
    - DuckDuckGo API
    - Tavily API
    """
    
    async def search(self, query: str, num_results: int = 5) -> List[SearchResult]:
        """
        Mock search - returns placeholder results.
        
        Replace with actual API call in production.
        """
        logger.warning(
            "Using mock search - integrate real search API for production",
            query=query
        )
        
        return [
            SearchResult(
                title=f"Result {i+1} for: {query}",
                url=f"https://example.com/result-{i+1}",
                snippet=f"This is a mock result for query: {query}. "
                        f"Integrate a real search API for production use."
            )
            for i in range(num_results)
        ]

