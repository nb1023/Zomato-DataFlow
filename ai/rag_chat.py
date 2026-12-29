import os
import numpy as np
import pandas as pd
import streamlit as st
import snowflake.connector

from google import genai
from google.genai import types
from dotenv import load_dotenv

load_dotenv()

# Gemini models
EMBEDDING_MODEL = "gemini-embedding-001"
CHAT_MODEL = "gemini-3.5-flash-lite"

NEW_REVIEWS = 100
TOP_K = 5
CACHE_FILE = "review_embeddings_gemini.parquet"

# Gemini client
client = genai.Client(
    api_key=os.getenv("GEMINI_API_KEY")
)


def read_reviews_from_snowflake():

    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
    )

    try:
        query = f"""
            SELECT REVIEW_ID, CITY, RATING, COMMENT
            FROM ZOMATO.STAGING.STG_REVIEWS
            WHERE COMMENT IS NOT NULL
            ORDER BY RANDOM()
            LIMIT 500
        """

        df = conn.cursor().execute(query).fetch_pandas_all()

    finally:
        conn.close()

    df.columns = [col.lower() for col in df.columns]

    return df


# Generate embeddings for customer reviews

def embed_documents(texts):

    all_embeddings = []

    BATCH_SIZE = 100

    for i in range(0, len(texts), BATCH_SIZE):

        batch = texts[i:i + BATCH_SIZE]

        print(
            f"Generating embeddings for reviews "
            f"{i + 1} to {i + len(batch)}"
        )

        response = client.models.embed_content(
            model=EMBEDDING_MODEL,
            contents=batch,
            config=types.EmbedContentConfig(
                task_type="RETRIEVAL_DOCUMENT"
            )
        )

        batch_embeddings = [
            item.values
            for item in response.embeddings
        ]

        all_embeddings.extend(batch_embeddings)

    return all_embeddings

# Generate embedding for user question


def embed_query(text):

    response = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=text,
        config=types.EmbedContentConfig(
            task_type="RETRIEVAL_QUERY"
        )
    )

    return response.embeddings[0].values


@st.cache_data
def load_reviews():

    if os.path.exists(CACHE_FILE):
        return pd.read_parquet(CACHE_FILE)

    df = read_reviews_from_snowflake()

    if df.empty:
        return df

    df["embedding"] = embed_documents(
        df["comment"].astype(str).tolist()
    )

    df.to_parquet(CACHE_FILE)

    return df


st.title("Chat with your Zomato Reviews")

st.caption(
    f"Searching {NEW_REVIEWS} reviews, "
    f"answering with {CHAT_MODEL}"
)


# Cosine similarity
def cosine_similarity(vec_a, vec_b):

    denominator = (
        np.linalg.norm(vec_a) *
        np.linalg.norm(vec_b)
    )

    if denominator == 0:
        return 0.0

    return np.dot(vec_a, vec_b) / denominator


# Retrieve the most relevant reviews
def find_similar_reviews(question, df):

    question_vector = embed_query(question)

    scores = []

    for review_vector in df["embedding"]:

        scores.append(
            cosine_similarity(
                question_vector,
                review_vector
            )
        )

    df = df.copy()
    df["score"] = scores

    return df.nlargest(TOP_K, "score")


# Generate answer using Gemini
def ask_llm(question, top_reviews):

    context = ""

    for _, row in top_reviews.iterrows():

        context += (
            f"({row['city']}, {row['rating']} stars) "
            f"{row['comment']}\n"
        )

    system_prompt = (
        "You are an assistant analyzing Zomato customer reviews. "
        "Answer ONLY using the customer reviews provided. "
        "Be concise. If the reviews don't cover the question, "
        "clearly say that the available reviews do not contain "
        "enough information."
    )

    user_prompt = f"""
    Question: {question}

    Customer Reviews:
    {context}
    """

    response = client.models.generate_content(
        model=CHAT_MODEL,
        contents=user_prompt,
        config=types.GenerateContentConfig(
            system_instruction=system_prompt,
            temperature=0.2
        )
    )

    return response.text


# Streamlit application
review_df = load_reviews()

if review_df.empty:

    st.warning("No customer reviews found in Snowflake.")

else:

    question = st.text_input(
        "Ask a question about your reviews:",
        placeholder=(
            "e.g. What are the most common "
            "complaints about delivery?"
        )
    )

    if question:

        with st.spinner("Searching reviews and generating answer..."):

            top_reviews = find_similar_reviews(
                question,
                review_df
            )

            answer = ask_llm(
                question,
                top_reviews
            )

        st.markdown("**Answer:**")
        st.write(answer)

        with st.expander("Reviews used to build this answer"):

            st.dataframe(
                top_reviews[
                    ["city", "rating", "comment"]
                ],
                hide_index=True
            )
