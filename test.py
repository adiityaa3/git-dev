import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
from collections import defaultdict


class AsyncWebCrawler:
    def __init__(self, max_depth=2, max_concurrency=10):
        self.max_depth = max_depth
        self.visited = set()
        self.graph = defaultdict(set)
        self.semaphore = asyncio.Semaphore(max_concurrency)

    async def fetch(self, session, url):
        async with self.semaphore:
            try:
                async with session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(total=10)
                ) as response:
                    if response.status == 200:
                        return await response.text()
            except Exception as e:
                print(f"Error fetching {url}: {e}")
            return None

    def extract_links(self, base_url, html):
        soup = BeautifulSoup(html, "html.parser")
        links = set()

        for tag in soup.find_all("a", href=True):
            href = tag["href"]
            full_url = urljoin(base_url, href)

            parsed = urlparse(full_url)
            normalized = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"

            if parsed.scheme in {"http", "https"}:
                links.add(normalized)

        return links

    async def crawl_page(self, session, url, depth):
        if depth > self.max_depth or url in self.visited:
            return

        self.visited.add(url)

        print(f"Crawling [{depth}] {url}")

        html = await self.fetch(session, url)
        if not html:
            return

        links = self.extract_links(url, html)

        tasks = []

        for link in links:
            self.graph[url].add(link)

            if link not in self.visited:
                tasks.append(
                    self.crawl_page(
                        session,
                        link,
                        depth + 1
                    )
                )

        await asyncio.gather(*tasks, return_exceptions=True)

    async def crawl(self, start_url):
        async with aiohttp.ClientSession(
            headers={
                "User-Agent":
                "AsyncCrawler/1.0"
            }
        ) as session:
            await self.crawl_page(
                session,
                start_url,
                depth=0
            )

    def pagerank(self, iterations=20, damping=0.85):
        pages = list(self.graph.keys())

        if not pages:
            return {}

        n = len(pages)
        rank = {page: 1 / n for page in pages}

        for _ in range(iterations):
            new_rank = {}

            for page in pages:
                score = (1 - damping) / n

                for src in pages:
                    if page in self.graph[src]:
                        outbound = len(self.graph[src]) or 1
                        score += damping * rank[src] / outbound

                new_rank[page] = score

            rank = new_rank

        return dict(
            sorted(
                rank.items(),
                key=lambda x: x[1],
                reverse=True
            )
        )

    def print_graph(self):
        print("\nSITE GRAPH")
        print("-" * 50)

        for page, links in self.graph.items():
            print(f"\n{page}")
            for link in sorted(links):
                print(f"  -> {link}")


async def main():
    crawler = AsyncWebCrawler(
        max_depth=2,
        max_concurrency=20
    )

    start_url = "https://example.com"

    await crawler.crawl(start_url)

    crawler.print_graph()

    print("\nPAGE RANK")
    print("-" * 50)

    for page, score in crawler.pagerank().items():
        print(f"{score:.5f}  {page}")


if __name__ == "__main__":
    asyncio.run(main())
