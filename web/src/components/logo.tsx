import Image from "next/image";
import Link from "next/link";

export function Logo({ size = 32, linked = true }: { size?: 32 | 56; linked?: boolean }) {
  const content = (
    <>
      <Image className="logo__mark" src="/brand/lumescope-mark.svg" alt="" width={size} height={size} unoptimized />
      <span className="logo__word" aria-hidden={linked ? true : undefined}>
        lumescope
      </span>
    </>
  );
  if (!linked) {
    return (
      <span className="logo" data-size={size}>
        {content}
      </span>
    );
  }
  return (
    <Link className="logo" href="/" aria-label="Lumescope, início" data-size={size}>
      {content}
    </Link>
  );
}
