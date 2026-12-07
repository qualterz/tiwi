export function TiwiLogo(props: { class?: string }) {
  return (
    <svg
      viewBox="24 37 464 438"
      fill="none"
      aria-hidden="true"
      class={props.class}
    >
      <polygon points="134,37 178,37 256,115 212,115" fill="currentColor" />
      <polygon points="290,37 334,37 256,115 212,115" fill="currentColor" />
      <polygon points="444,115 488,159 488,475 444,431" fill="#F01E16" />
      <polygon points="24,431 444,431 488,475 68,475" fill="#AD120C" />
      <rect x="62" y="153" width="344" height="240" fill="#0A0A0A" />
      <path
        d="M 24 115 H 444 V 431 H 24 Z M 62 153 V 393 H 406 V 153 Z"
        fill="currentColor"
        fill-rule="evenodd"
      />
      <polygon
        points="118,185 270,185 270,231 218,231 218,361 170,361 170,231 118,231"
        fill="currentColor"
      />
      <polygon points="250,253 352,307 250,361" fill="#FF2419" />
    </svg>
  );
}
