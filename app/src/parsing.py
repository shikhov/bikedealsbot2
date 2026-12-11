import json
import re
import urllib.parse
from itertools import product

import crcmod.predefined
from aiohttp import ClientSession, ClientTimeout
from bs4 import BeautifulSoup
from curl_cffi import requests as curl
from urllib.parse import urljoin, urlparse, urlunparse

from constants import STATUS_OK, STATUS_TIMEOUTERROR, STATUS_PARSINGERROR

crc16 = crcmod.predefined.Crc('crc-16')
crc32 = crcmod.predefined.Crc('crc-32')

def build_headers(url: str) -> dict[str, str]:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        return {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:145.0) "
                "Gecko/20100101 Firefox/145.0"
            ),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.8,ru;q=0.5,ru-RU;q=0.3",
            "Origin": origin,
            "Referer": url,
        }


async def parseSB(url, httptimeout):
    headers = {
        'Cookie': 'country=RU; currency_relaunch=EUR; vat=hide'
    }
    try:
        async with curl.AsyncSession() as session:
            response = await session.get(url, impersonate='safari15_5', timeout=httptimeout, headers=headers)
            content = response.text
            url = response.url

        soup = BeautifulSoup(content, 'lxml')
        prodid = str(crc32.new(url.encode('utf-8')).crcValue)
        name = soup.find('title').text

        def findVarnames(tag):
            return tag.name == 'a' and 'meta-id' in tag.attrs

        varnames = {}
        for x in soup.find_all(findVarnames):
            varnames[x['meta-id']] = x.text.strip()

        instock = {}
        for x in soup.find_all('span', {'class': 'dropdownbox-eta'}):
            instock[x['meta-id']] = False if 'uk-text-danger' in x['class'] else True

        variants = {}
        for x in soup.find_all('span', {'class': 'dropdownbox-price'}):
            if len(varnames) == 1:
                skuid = '0'
                variant = ''
            else:
                skuid = x['meta-id']
                variant = varnames[x['meta-id']]
            variants[skuid] = {}
            variants[skuid]['variant'] = variant
            variants[skuid]['prodid'] = prodid
            pricetxt = re.sub(r'[^0-9.]', '', x.text)
            variants[skuid]['price'] = int(float(pricetxt))
            variants[skuid]['currency'] = 'EUR'
            variants[skuid]['store'] = 'SB'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = name
            variants[skuid]['instock'] = instock[x['meta-id']]

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}
    

async def fetch_B24(url: str, httptimeout: int, impersonate: str):

    POW_RE = re.compile(
        r"var\s+i\s*=\s*(\d+)\s*;"
        r'\s*var\s+j\s*=\s*i\s*\+\s*Number\(\s*((?:"\d+"\s*\+\s*)*"\d+")\s*\)\s*;',
        re.S,
    )
    REFRESH_RE = re.compile(r"url\s*=\s*['\"]?([^'\"\s>]+)", re.I)
    BM_VERIFY_RE = re.compile(r'"bm-verify"\s*:\s*"([^"]+)"')


    def without_query_param(url: str, param_name: str) -> str:
        parsed = urlparse(url)
        query_parts = [
            part
            for part in parsed.query.split("&")
            if part and part.split("=", 1)[0] != param_name
        ]
        return urlunparse(parsed._replace(query="&".join(query_parts)))


    def get_refresh_url(soup: BeautifulSoup, base_url: str) -> str | None:
        if not soup.head:
            return None

        meta = soup.head.find(
            "meta",
            attrs={"http-equiv": lambda value: value and value.lower() == "refresh"},
        )
        if not meta:
            return None

        match = REFRESH_RE.search(meta.get("content", ""))
        if not match:
            return None

        return urljoin(base_url, match.group(1))


    def get_pow(soup: BeautifulSoup) -> int:
        for script in soup.find_all("script"):
            match = POW_RE.search(script.get_text())
            if not match:
                continue

            i = int(match.group(1))
            number_parts = re.findall(r'"(\d+)"', match.group(2))
            return i + int("".join(number_parts))

        raise ValueError("Не найден скрипт с вычислением pow")


    def get_bm_verify(soup: BeautifulSoup) -> str:
        for script in soup.find_all("script"):
            match = BM_VERIFY_RE.search(script.get_text())
            if match:
                return match.group(1)

        raise ValueError("Не найден bm-verify token в challenge-скрипте")


    def is_interstitial_challenge(html: str) -> bool:
        return "/_sec/verify?provider=interstitial" in html and '"bm-verify"' in html


    def solve_interstitial_challenge(session: curl.Session, response: curl.Response) -> curl.Response:
        html = response.text
        soup = BeautifulSoup(html, "lxml")
        page_url = response.url

        pow_value = get_pow(soup)
        bm_verify = get_bm_verify(soup)
        fallback_url = get_refresh_url(soup, page_url)

        parsed = urlparse(page_url)
        verify_url = f"{parsed.scheme}://{parsed.netloc}/_sec/verify?provider=interstitial"
        headers = build_headers(page_url)

        verify_response = session.post(
            verify_url,
            json={"bm-verify": bm_verify, "pow": pow_value},
            headers=headers,
            impersonate=impersonate,
            timeout=httptimeout,
        )
        verify_response.raise_for_status()

        try:
            data = verify_response.json()
        except json.JSONDecodeError:
            data = {}

        if data.get("location"):
            next_url = urljoin(page_url, data["location"])
        elif data.get("reload") is True:
            next_url = without_query_param(page_url, "bm-verify")
        elif fallback_url:
            next_url = fallback_url
        else:
            next_url = page_url

        return session.get(
            next_url,
            headers=build_headers(next_url),
            impersonate=impersonate,
            timeout=httptimeout,
        )


    def fetch_original_page(url: str):
        session = curl.Session()
        response = session.get(
            url,
            headers=build_headers(url),
            impersonate=impersonate,
            timeout=httptimeout,
        )
        response.raise_for_status()

        if not is_interstitial_challenge(response.text):
            return response

        final_response = solve_interstitial_challenge(session, response)
        final_response.raise_for_status()
        return final_response.text, session.cookies

    return fetch_original_page(url)


async def parseB24(url, httptimeout):
    try:
        IMPERSONATE = "firefox"
        content, cookies = await fetch_B24(url, httptimeout, IMPERSONATE)

        soup = BeautifulSoup(content, 'lxml')
        res = soup.find('div', {'id': 'add-to-cart'})
        jsdata = json.loads(res['data-props'])

        price = int(float(jsdata['ga4GtmData']['price']))
        prodid = str(jsdata['ga4GtmData']['item_id'])
        name = jsdata['ga4GtmData']['item_name']
        currency = jsdata['productDetailPrice']['currencyCode']
        coeff = 1.191

        jsurl = f'https://www.bike24.com/api/product/{prodid}/availability?deliveryCountryId=4&zipCode='
        async with curl.AsyncSession() as s:            
            response = await s.get(
                jsurl,
                impersonate='firefox',
                timeout=httptimeout,
                cookies=cookies,
                headers=build_headers(url))        
            availdata = response.text

        availdict = {}
        availjson = json.loads(availdata)
        for key, value in availjson['availabilityVariantsList'].items():
            if ',' in key:
                skuid_parts = key.split(',')
                tmp = []
                for part in skuid_parts:                    
                    tmp.append(part.split('=')[-1])
                s = '_'.join(sorted(tmp)).encode('utf-8')
                skuid = str(crc16.new(s).crcValue)
            elif '=' in key:
                skuid = key.split('=')[-1]
            else:
                skuid = key
            availdict[skuid] = value['availability']['currentStock'] > 0

        variants = {}

        if jsdata['productOptionList']:            
            options = jsdata['productOptionList']
            lists = [opt['optionValueList'] for opt in options]
            combos = {}
            for combo in product(*lists):
                ids = []
                optnames = []
                surcharge = 0
                for x in combo:
                    optname = x['name'].replace('not deliverable: ', '')
                    optname = re.sub(r' - add \d+.+$', '', optname)
                    optnames.append(optname)
                    ids.append(str(x['id']))                    
                    surcharge += x['surcharge']

                if len(ids) > 1:                      
                    s = "_".join(sorted(ids)).encode('utf-8')
                    key = str(crc16.new(s).crcValue)
                else:
                    key = ids[0]                    

                combos[key] = {
                    "variant": ', '.join(optnames),
                    "surcharge": surcharge
                }

            for skuid, sku in combos.items():
                variants[skuid] = {}
                variants[skuid]['instock'] = availdict[skuid]
                variants[skuid]['variant'] = sku['variant']
                variants[skuid]['prodid'] = prodid
                variants[skuid]['price'] = price + int(sku['surcharge']*coeff)
                variants[skuid]['currency'] = currency
                variants[skuid]['store'] = 'B24'
                variants[skuid]['url'] = url
                variants[skuid]['name'] = name
        else:
            variants['0'] = {}
            variants['0']['variant'] = ""
            variants['0']['prodid'] = prodid
            variants['0']['price'] = price
            variants['0']['currency'] = currency
            variants['0']['store'] = 'B24'
            variants['0']['url'] = url
            variants['0']['name'] = name
            variants['0']['instock'] = availdict[prodid]

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


async def parseTI(url, httptimeout):
    id_pais = 164
    headers = {
        'Cookie': f'id_pais={id_pais}',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0',
        'Host': 'www.tradeinn.com',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.8,ru;q=0.5,ru-RU;q=0.3',
        'Accept-Encoding': 'gzip, deflate, br'
    }
    timeout = ClientTimeout(total=httptimeout)
    url = url.replace(chr(160), '')
    url = urllib.parse.quote(url, safe=':/')

    try:
        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(url) as response:
                url = str(response.url)

        rg = re.search(r'(https://www\.tradeinn\.com/)(.+?)/(.+?)(/\S+/)(\d+)/p', url)
        url = rg.group(1) + 'bikeinn/en' + rg.group(4) + rg.group(5) + '/p'
        prodid = rg.group(5)
        jsurl = f'https://dc.tradeinn.com/{prodid}'
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0',
            'Accept': '*/*',
            'Accept-Language': 'en-US,en;q=0.8,ru;q=0.5,ru-RU;q=0.3',
            'Accept-Encoding': 'gzip, deflate, br',
            'Connection': 'keep-alive',
            'Referer': url,
            'Origin': 'https://www.tradeinn.com'
        }

        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(jsurl) as response:
                jscontent = await response.text()

        jsdata = json.loads(jscontent)['_source']
        name = jsdata['marca'] + ' ' + jsdata['model']['eng']
        variants = {}
        for var in jsdata['productes']:
            if not var['sellers']: continue
            prices = {x['id_pais']: x['precio'] for s in var['sellers'] for x in s['precios_paises']}
            if id_pais not in prices: continue

            skuid = var['id_producte']
            variants[skuid] = {}
            varname = filter(None, [var['talla'], var['talla2'], var['color']])
            variants[skuid]['variant'] = ' '.join(varname)
            variants[skuid]['prodid'] = prodid
            variants[skuid]['price'] = int(prices[id_pais])
            variants[skuid]['currency'] = 'RUB'
            variants[skuid]['store'] = 'TI'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = name
            variants[skuid]['instock'] = True

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


def bcSizeLabels(html: str) -> dict[str, str]:
    match = re.search(r'id="__NUXT_DATA__">(.*?)</script>', html, re.S)
    if not match:
        return {}

    try:
        payload = json.loads(match.group(1))
    except json.JSONDecodeError:
        return {}

    if not isinstance(payload, list):
        return {}

    def resolve(index, depth=0):
        if not isinstance(index, int):
            return index
        if index < 0 or index >= len(payload) or depth > 20:
            return None
        value = payload[index]
        if isinstance(value, dict):
            return {key: resolve(ref, depth + 1) for key, ref in value.items()}
        if isinstance(value, list):
            return [resolve(ref, depth + 1) for ref in value]
        return value

    def attrLabel(attr):
        if not isinstance(attr, dict):
            return None
        values = attr.get('values')
        if isinstance(values, list):
            values = values[0] if values else None
        return values.get('label') if isinstance(values, dict) else None

    def sizeLabel(attributes):
        best = None
        for attr in attributes.values():
            if not isinstance(attr, dict):
                continue
            label = (attr.get('label') or '').strip().lower()
            if 'size' not in label:
                continue
            value = attrLabel(attr)
            if not value:
                continue
            rank = 0 if label == 'size' else 1 if label in ('shoe size', 'frame size') else 2
            if best is None or rank < best[0]:
                best = (rank, value)
        return best[1] if best else None

    labels = {}
    for value in payload:
        if not isinstance(value, dict):
            continue
        if 'referenceKey' not in value or 'attributes' not in value:
            continue

        reference = resolve(value['referenceKey'])
        attributes = resolve(value['attributes'])
        if not isinstance(reference, str) or not reference.isdigit() or not isinstance(attributes, dict):
            continue

        size = sizeLabel(attributes)
        if size:
            labels[reference] = size

    return labels


async def parseBC(url, httptimeout):
    headers = {}
    timeout = ClientTimeout(total=httptimeout)
    url = url.replace('//www.bike-components.de/', '//www.bike-components.com/')
    try:
        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(url) as response:
                content = await response.text()
                url = str(response.url)

        def findVariants(tag):
            return tag.name == 'script' and tag.get('type') == 'application/ld+json'

        def nodeTypes(node):
            types = node.get('@type')
            return types if isinstance(types, list) else [types]

        def findNode(nodes, name):
            return next((n for n in nodes if name in nodeTypes(n)), None)

        def getOffer(node):
            offers = node.get('offers')
            if isinstance(offers, list):
                offers = offers[0] if offers else {}
            return offers or {}

        def getName(node):
            brand = node.get('brand')
            brand = brand.get('name') if isinstance(brand, dict) else brand
            name = node.get('name') or ''
            if brand and not name.lower().startswith(brand.lower()):
                name = f'{brand} {name}'
            return name.strip()

        soup = BeautifulSoup(content, 'lxml')
        nodes = []
        for x in soup.find_all(findVariants):
            try:
                jsdata = json.loads(x.get_text())
            except json.JSONDecodeError:
                continue
            stack = [jsdata]
            while stack:
                item = stack.pop()
                if isinstance(item, list):
                    stack.extend(item)
                elif isinstance(item, dict):
                    if item.get('@graph'):
                        stack.extend(item['@graph'])
                        continue
                    nodes.append(item)

        sizes = bcSizeLabels(content)

        group = findNode(nodes, 'ProductGroup')
        product = findNode(nodes, 'Product')

        if group:
            prodid = str(group.get('productGroupID') or '')
            name = getName(group)
            skus = group.get('hasVariant') or []
        elif product:
            prodid = str(product.get('sku') or '')
            name = getName(product)
            skus = [product]
        else:
            return {'status': STATUS_PARSINGERROR, 'variants': None}

        variants = {}
        for sku in skus:
            offer = getOffer(sku)
            if not offer.get('price'):
                continue

            sku_id = str(sku.get('sku') or prodid)
            skuid = sku_id.replace(prodid, '').replace('-', '') or prodid or '0'
            variant = sku.get('name') or ''
            size = sizes.get(sku_id)
            if size and not variant.lower().endswith(size.lower()):
                variant = f'{variant}, {size}'

            variants[skuid] = {}
            variants[skuid]['variant'] = variant
            variants[skuid]['prodid'] = prodid
            variants[skuid]['price'] = int(float(offer['price'])*0.84)
            variants[skuid]['currency'] = offer.get('priceCurrency') or 'EUR'
            variants[skuid]['store'] = 'BC'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = name
            variants[skuid]['instock'] = 'InStock' in str(offer.get('availability') or '')

        if not variants:
            return {'status': STATUS_PARSINGERROR, 'variants': None}

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


async def parseBD(url, httptimeout):
    try:
        async with curl.AsyncSession() as session:
            response = await session.get(url, impersonate='safari15_5', timeout=httptimeout)
            content = response.text
            url = response.url

        matches = re.search(r'dataLayer.push\((\{"event":.+?)\);', content, re.DOTALL)
        jsdata = json.loads(matches.group(1))['ecommerce']['items'][0]
        name = jsdata['item_brand'] + ' ' + jsdata['item_name']
        prodid = str(crc32.new(url.encode('utf-8')).crcValue)
        
        variants = {}
        soup = BeautifulSoup(content, 'lxml')
        res = soup.find('form', {'data-nele-variant-data': True})

        if res:
            jsdata = json.loads(res.get('data-nele-variant-data'))
            for offer in jsdata['siblings']:
                varname = offer['variantName']
                skuid = str(crc16.new(varname.encode('utf-8')).crcValue)
                variants[skuid] = {}
                variants[skuid]['variant'] = varname
                variants[skuid]['prodid'] = prodid
                variants[skuid]['price'] = int(offer['calculatedPrice']['unitPrice'])
                variants[skuid]['currency'] = 'EUR'
                variants[skuid]['store'] = 'BD'
                variants[skuid]['url'] = url
                variants[skuid]['name'] = name
                variants[skuid]['instock'] = offer['available']
        else:
            res = soup.find('script', {'type': 'application/ld+json'})
            jsdata = json.loads(res.string)[0]
            offer = jsdata['offers'][0]
            variants['0'] = {}
            variants['0']['variant'] = ''
            variants['0']['prodid'] = prodid
            variants['0']['price'] = int(offer['price'])
            variants['0']['currency'] = offer['priceCurrency']
            variants['0']['store'] = 'BD'
            variants['0']['url'] = url
            variants['0']['name'] = jsdata['brand']['name'] + ' ' + jsdata['name']
            variants['0']['instock'] = (offer['availability'] != 'https://schema.org/OutOfStock')

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


async def parseCRC(url, httptimeout):
    def getVarName(variant):
        tmp = []
        attrs = {x['name']: x for x in variant['attributes']}
        for filterableAttribute in jsbody['filterableAttributes']:
            key = filterableAttribute['name']
            if not attrs.get(key): continue
            varAttValue = attrs.get(key)['value']
            if isinstance(varAttValue, dict):
                tmp.append(varAttValue['label'])
            else:
                tmp.append(varAttValue)

        return ', '.join(tmp)

    headers = {
        'Cookie': 'countryCode=KZ; languageCode=en; currencyCode=USD'
    }
    timeout = ClientTimeout(total=httptimeout)
    try:
        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(url) as response:
                content = await response.text()
                url = str(response.url)

        matches = re.search(r'type="application/json">(.+)</script>', content, re.DOTALL)
        jsdata = json.loads(matches.group(1))
        jsbody = jsdata['props']['pageProps']['renderGraph']['page']['components']['body'][0]
        jsvariants = jsbody['variants']

        variants = {}
        for variant in jsvariants:
            skuid = str(crc16.new((variant['sku']).encode('utf-8')).crcValue)
            variants[skuid] = {}
            variants[skuid]['variant'] = getVarName(variant)
            variants[skuid]['prodid'] = jsbody['key']
            variants[skuid]['price'] = int(variant['price']['current']['centAmount']/100)
            variants[skuid]['currency'] = variant['price']['current']['currencyCode']
            variants[skuid]['store'] = 'CRC'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = jsbody['name']
            variants[skuid]['instock'] = variant['stockLevel']['inStock']

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


async def parseA4C(url, httptimeout):
    headers = {}
    timeout = ClientTimeout(total=httptimeout)
    try:
        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(url) as response:
                content = await response.text()
                url = str(response.url)

        prodid = str(crc32.new(url.encode('utf-8')).crcValue)        
        matches = re.search(r'_ReStockConfig.product = {(.+?)};', content, re.DOTALL)
        jsraw = matches.group(1)
        jsraw = re.sub(r',(\s*[}\]])', r'\1', jsraw)
        jsraw = re.sub(r'(\w+)\s*:', r'"\1":', jsraw)
        jsraw = '{' + jsraw + '}'
        jsdata = json.loads(jsraw)
        name = jsdata['title'].split(' - ')[0]
        variants = {}
        for x in jsdata['variants']:
            skuid = str(crc16.new(str(x['id']).encode('utf-8')).crcValue)
            variants[skuid] = {}
            variants[skuid]['variant'] = x['title']
            variants[skuid]['prodid'] = prodid
            variants[skuid]['price'] = int(x['price']/100)
            variants[skuid]['currency'] = 'EUR'
            variants[skuid]['store'] = 'A4C'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = name
            variants[skuid]['instock'] = x['available']

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}


async def parseLG(url, httptimeout):
    headers = {}
    timeout = ClientTimeout(total=httptimeout)
    try:
        async with ClientSession(headers=headers, timeout=timeout) as session:
            async with session.get(url) as response:
                content = await response.text()
                url = str(response.url)

        def findData(tag):
            return tag.name == 'article' and tag.get('id') == 'product-new'

        soup = BeautifulSoup(content, 'lxml')
        res = soup.find_all(findData)
        jsdata = json.loads(res[0]['data-json'])
        variants = {}
        for x in jsdata['options']:
            skuid = str(x['sourceId'])
            variants[skuid] = {}
            variants[skuid]['variant'] = (', ').join(sorted(x['attributes'].values()))
            variants[skuid]['prodid'] = str(jsdata['originId'])
            variants[skuid]['price'] = int(x['price']['price0'])
            variants[skuid]['currency'] = 'USD'
            variants[skuid]['store'] = 'LG'
            variants[skuid]['url'] = url
            variants[skuid]['name'] = jsdata['title']
            variants[skuid]['instock'] = x['quantity'] > 0

        return {'status': STATUS_OK, 'variants': variants}
    except TimeoutError:
        return {'status': STATUS_TIMEOUTERROR, 'variants': None}
    except Exception:
        return {'status': STATUS_PARSINGERROR, 'variants': None}
