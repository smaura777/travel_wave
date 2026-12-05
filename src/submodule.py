from workers import Response, WorkerEntrypoint, fetch 
import json 
import serpapi 
import asyncpg


def get_hello_message():
    return "Hello World!"

def fetchSerpApi():
        print("Hello Serp")
        #serp_resp = self.fetchSerpApi()
        # client = serpapi.Client(api_key=f"{self.env.SERPAPI_KEY}")
        # results = client.search({
        #     "engine": "google_flights_deals",
        #     "hl": "en",
        #     "gl": "us",
        #     "departure_id": "JFK",
        #     "currency": "USD",
        #     "adults": "3",
        #     "children": "0",
        #     "infants_in_seat": "0",
        #     "stops": "0",
        #     "max_price": "800",
        #     "query": "beach vacation"
        # })
        # return results

async def park():
        api_url = "https://httpbin.io/json"
        # Async fetch request 
        api_response = await fetch(
                api_url,
                method="GET",
                headers={
                "Accept": "application/json",
                "User-Agent": "Cloudflare-Python-Workers"
            })
        # check for errors 
        if not api_response: 
                return Response.json(
                {"error": "failed to fetch data", "status": api_response.status},
                    status=api_response.status 
                )
          
        # Parse json 
        data = await api_response.json()
        return Response.json(
                    {
                        "source": "external-api",
                        "title": data["slideshow"]["title"],
                        "raw-response": data,
                        "serp": serp_resp["search_metadata"]["status"]
                    }
                )



  # return Response.json(
        #     {
        #         "source": "external-api",
        #         "serp": serp_resp["search_metadata"]["status"],
        #         "duration": serp_resp["search_metadata"]["total_time_taken"],
        #         "deal_one": serp_resp["deals"][0]
        #     }
        # )