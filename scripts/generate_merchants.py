import json
import random

cities_info = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Fès": (34.0181, -5.0078),
    "Tanger": (35.7595, -5.8340),
    "Agadir": (30.4278, -9.5981),
    "Oujda": (34.6867, -1.9114),
    "Meknès": (33.8935, -5.5473),
    "Kénitra": (34.2610, -6.5802),
    "Tétouan": (35.5889, -5.3626)
}

categories = [
    "épicerie", "carburant", "télécom", "restauration", 
    "pharmacie", "e-commerce", "habillement", "services"
]

merchant_names_prefix = {
    "épicerie": ["Superette", "BIM", "Epicerie", "Marjane Market", "Carrefour Express", "Alimentation Générale"],
    "carburant": ["Afriquia", "Shell", "TotalEnergies", "Winxo", "Petrom"],
    "télécom": ["Maroc Telecom Boutique", "Orange Shop", "inwi Store", "Telecom Express"],
    "restauration": ["Café", "Restaurant", "Snack", "Pizzeria", "Boulangerie Patisserie", "Cafétéria"],
    "pharmacie": ["Pharmacie", "ParaPharmacie", "Pharmacie de Nuit"],
    "e-commerce": ["TechStore Express", "ElectroMaroc", "ModeShop", "Livraison Express"],
    "habillement": ["Boutique Mode", "Prêt-à-porter", "Textile & Style", "Chaussures & Co"],
    "services": ["Pressing", "Lavage Auto", "Coiffure & Beauté", "Optique & Vision"]
}

random.seed(42)

merchants = []
for i in range(1, 301):
    m_id = f"M-{i:03d}"
    city = random.choice(list(cities_info.keys()))
    base_lat, base_lon = cities_info[city]
    # Small jitter around city center
    lat = round(base_lat + random.uniform(-0.05, 0.05), 6)
    lon = round(base_lon + random.uniform(-0.05, 0.05), 6)
    cat = random.choice(categories)
    prefix = random.choice(merchant_names_prefix[cat])
    suffix = random.choice(["du Centre", "Atlas", "Al Amal", "Al Madina", "Riad", "Hassan II", "Ibn Battouta", "Palmiers", "Corniche", "Agdal", "Gauthier", "Maarif", "Gueliz"])
    name = f"{prefix} {suffix}"
    
    merchants.append({
        "merchant_id": m_id,
        "name": name,
        "city": city,
        "category": cat,
        "latitude": lat,
        "longitude": lon
    })

output_path = "C:/Users/DADAA/Desktop/BigData/data/merchants.json"
with open(output_path, "w", encoding="utf-8") as f:
    json.dump(merchants, f, ensure_ascii=False, indent=2)

print(f"Generated {len(merchants)} merchants in {output_path}")
