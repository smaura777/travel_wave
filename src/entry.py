from workers import Response, WorkerEntrypoint, fetch 
from submodule import get_hello_message
import json 
import serpapi 


class Default(WorkerEntrypoint):

    def fetchSerpApi(self):
        print("Hello Serp")
        client = serpapi.Client(api_key="1796ab8754b4e6fa56dbf368bef3dd673565e401ace6e7e8fcd25a18e5f678ce")
        results = client.search({
            "engine": "google_flights_deals",
            "hl": "en",
            "gl": "us",
            "departure_id": "JFK",
            "currency": "USD",
            "adults": "3",
            "children": "0",
            "infants_in_seat": "0",
            "stops": "0",
            "max_price": "800",
            "query": "beach vacation"
        })
        return results

    async def fetch(self, request):
        api_url = "https://httpbin.io/json"

        serp_resp = self.fetchSerpApi()
        #print(serp_resp)
        print(serp_resp["search_metadata"]["status"]) 

        # Async fetch request 
        api_response = await fetch(
            api_url,
            method="GET",
            headers={
                "Accept": "application/json",
                "User-Agent": "Cloudflare-Python-Workers"
            }
        )
        # check for errors 
        if not api_response: 
            return Response.json(
                {"error": "failed to fetch data", "status": api_response.status},
                status=api_response.status 
            )

        # Parse json 
        data = await api_response.json()

        # return processed data as json 

        return Response.json(
            {
                "source": "external-api",
                "title": data["slideshow"]["title"],
                "raw-response": data,
                "serp": serp_resp["search_metadata"]["status"]
            }
        )
