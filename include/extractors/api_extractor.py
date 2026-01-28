"""
Extrator genérico de APIs REST
"""
import requests
from typing import Any
import logging

logger = logging.getLogger(__name__)


class APIExtractor:
    """Extrator genérico para APIs REST com retry"""
    
    def __init__(self, base_url: str, timeout: int = 3, retries: int = 1):
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.session = requests.Session()
        
        # Configurar retry
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry
        
        retry_strategy = Retry(
            total=retries,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
    
    def get(self, endpoint: str) -> Any:
        """Faz requisição GET e retorna JSON"""
        url = f"{self.base_url}/{endpoint}"
        start_time = time.time()
        
        try:
            log_structured("info", "API request started", 
                          endpoint=endpoint, url=url)
            
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
            data = response.json()
            
            duration = time.time() - start_time
            record_count = len(data) if isinstance(data, list) else 1
            
            log_structured("info", "API request completed",
                          endpoint=endpoint,
                          status_code=response.status_code,
                          duration_seconds=round(duration, 2),
                          record_count=record_count,
                          response_size_bytes=len(response.content))
            
            return data
            
        except Exception as e:
            duration = time.time() - start_time
            log_structured("error", "API request failed",
                          endpoint=endpoint,
                          error=str(e),
                          duration_seconds=round(duration, 2))
            raise

