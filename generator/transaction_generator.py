#!/usr/bin/env python3
"""
Générateur de transactions bancaires pour la détection de fraude
Simule des transactions réalistes et les envoie vers Kafka
"""

import json
import random
import uuid
import time
from datetime import datetime
from confluent_kafka import Producer
import numpy as np

# ============ CONFIGURATION ============
# Adresse du serveur Kafka (nom du conteneur Docker)
KAFKA_BOOTSTRAP_SERVERS = 'kafka:9092'
# Nom du topic Kafka où les transactions seront envoyées
KAFKA_TOPIC = 'transactions'

# Tailles des populations (ajuster pour les tests puis augmenter)
N_BANK_X = 10000      # Nombre de clients de la Banque X (commencer avec 10k)
M_EXTERNAL = 20000    # Nombre de clients externes (banques A et B)
TOTAL_INDIVIDUALS = N_BANK_X + M_EXTERNAL

# ============ GÉNÉRATION DE LA POPULATION ============

def generate_income_power_law(n, min_income=1000, max_income=100000, alpha=2.0):
    """
    Génère des revenus selon une loi de puissance P(I) = C/I^2
    Cela crée une répartition réaliste : peu de riches, beaucoup de pauvres
    """
    # Utilisation de la distribution de Pareto (équivalente à une loi de puissance)
    incomes = np.random.pareto(alpha - 1, n) * min_income + min_income
    incomes = np.clip(incomes, min_income, max_income)
    return incomes.astype(int)

def generate_population():
    """
    Génère tous les individus avec leurs attributs :
    - Revenu mensuel
    - Dépense moyenne par transaction
    - Fréquence de transaction
    - Solde initial
    - Banque d'appartenance (X, A ou B)
    """
    individuals = {}
    
    # Génération des revenus selon la loi de puissance
    incomes = generate_income_power_law(TOTAL_INDIVIDUALS)
    
    for i in range(TOTAL_INDIVIDUALS):
        # Attribution de la banque : X pour les N premiers, A et B pour les autres
        if i < N_BANK_X:
            bank = 'X'
        elif (i - N_BANK_X) < M_EXTERNAL // 2:
            bank = 'A'
        else:
            bank = 'B'
        
        income = incomes[i]
        
        # Dépense moyenne : uniforme entre 0.1% et 1% du revenu mensuel
        min_spending = income / 1000   # 0.1% du revenu
        max_spending = income / 100    # 1% du revenu
        avg_spending = random.uniform(min_spending, max_spending)
        
        # Fréquence de transaction = revenu / dépense moyenne (transactions par mois)
        frequency = income / avg_spending
        
        # Solde initial : entre 0 et 3 mois de revenu
        initial_balance = random.uniform(0, 3 * income)
        
        individuals[i] = {
            'id': i,
            'bank': bank,
            'income': income,
            'avg_spending': avg_spending,
            'frequency': frequency,
            'balance': initial_balance,
            'total_sent': 0,      # Montant total envoyé (pour suivi)
            'total_received': 0   # Montant total reçu (pour suivi)
        }
    
    return individuals

# ============ GÉNÉRATION DES TRANSACTIONS ============

def should_transact(individual):
    """
    Détermine si un individu effectue une transaction à cette seconde
    La probabilité est basée sur sa fréquence mensuelle
    """
    # probabilité par seconde = fréquence / (30 jours * 24h * 3600s)
    prob = individual['frequency'] / (30 * 24 * 3600)
    return random.random() < prob

def generate_transaction_amount(sender):
    """
    Génère le montant d'une transaction
    Distribution normale autour de la dépense moyenne du sender
    """
    sigma = sender['avg_spending'] / 2  # Écart-type = moitié de la moyenne
    amount = random.gauss(sender['avg_spending'], sigma)
    # Le montant doit être positif et ne pas dépasser le solde
    amount = max(1, min(amount, sender['balance']))
    return amount

def generate_transactions(individuals):
    """
    Génère toutes les transactions pour la seconde courante
    Parcourt tous les individus et décide aléatoirement qui transige
    """
    transactions = []
    individuals_list = list(individuals.values())
    
    for sender in individuals_list:
        if should_transact(sender):
            # Choix aléatoire du destinataire (peut être de n'importe quelle banque)
            receiver = random.choice(individuals_list)
            
            # Génération du montant
            amount = generate_transaction_amount(sender)
            
            # Vérification des fonds suffisants
            if amount <= sender['balance']:
                # Création de la transaction
                transaction = {
                    'transaction_id': str(uuid.uuid4()),      # Identifiant unique
                    'timestamp': datetime.now().isoformat(),  # Horodatage
                    'sender_id': sender['id'],
                    'sender_bank': sender['bank'],
                    'receiver_id': receiver['id'],
                    'receiver_bank': receiver['bank'],
                    'amount': round(amount, 2),
                    'sender_balance_before': round(sender['balance'], 2),
                    'receiver_balance_before': round(receiver['balance'], 2)
                }
                
                # Mise à jour des soldes
                sender['balance'] -= amount
                receiver['balance'] += amount
                sender['total_sent'] += amount
                receiver['total_received'] += amount
                
                transactions.append(transaction)
    
    return transactions

# ============ PRODUCTEUR KAFKA ============

def delivery_report(err, msg):
    """
    Callback appelé après l'envoi d'un message à Kafka
    Permet de vérifier si l'envoi a réussi ou échoué
    """
    if err is not None:
        print(f'❌ Échec de livraison : {err}')
    else:
        print(f'✅ Message livré à {msg.topic()} [{msg.partition()}]')

def create_producer():
    """
    Crée et configure le producteur Kafka
    """
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'transaction-generator'
    }
    return Producer(conf)

# ============ BOUCLE PRINCIPALE ============

def main():
    """
    Fonction principale :
    1. Génère la population
    2. Connecte Kafka
    3. Boucle infiniment : génère les transactions et les envoie
    """
    print(f"🚀 Initialisation de la population de {TOTAL_INDIVIDUALS} individus...")
    individuals = generate_population()
    print(f"📊 Population générée : Banque X = {N_BANK_X}, Externes = {M_EXTERNAL}")
    
    print(f"🔌 Connexion à Kafka sur {KAFKA_BOOTSTRAP_SERVERS}...")
    producer = create_producer()
    
    print("💸 Démarrage de la génération de transactions. Appuyez sur Ctrl+C pour arrêter.")
    
    transaction_count = 0
    start_time = time.time()
    
    try:
        while True:
            # Génération des transactions pour cette seconde
            transactions = generate_transactions(individuals)
            
            # Envoi de chaque transaction à Kafka
            for tx in transactions:
                producer.produce(
                    KAFKA_TOPIC,
                    key=str(tx['transaction_id']),
                    value=json.dumps(tx),
                    callback=delivery_report
                )
                transaction_count += 1
            
            # Vidage du buffer pour garantir l'envoi
            producer.flush()
            
            # Affichage des statistiques toutes les 10 secondes (environ)
            if transaction_count % 100 == 0 and transaction_count > 0:
                elapsed = time.time() - start_time
                rate = transaction_count / elapsed
                print(f"📈 [{datetime.now().strftime('%H:%M:%S')}] "
                      f"Transactions envoyées : {transaction_count}, "
                      f"Débit : {rate:.1f} tx/s")
            
            # Attente de la prochaine seconde
            time.sleep(1)
            
    except KeyboardInterrupt:
        print(f"\n🛑 Arrêt. Total des transactions générées : {transaction_count}")
        producer.flush()
        print("👋 Fin du générateur")

if __name__ == "__main__":
    main()